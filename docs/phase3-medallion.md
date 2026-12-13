# Phase 3: Silver and Gold layers (medallion architecture)

Phase 3 builds two layers on top of the Bronze CDC table from Phase 2, using
Trino SQL on Apache Iceberg:

```
PostgreSQL ─► Debezium ─► Kafka ─► Iceberg sink ─► BRONZE  iceberg.bronze.access_logs_cdc   (append-only CDC log)
                                                     │
                                                     ▼  sql/silver/*.sql
                                    SILVER  iceberg.silver.access_logs              (current state per id)
                                            iceberg.silver.access_logs_quarantine   (rejected events)
                                                     │
                                                     ▼  sql/gold/*.sql
                                    GOLD    iceberg.gold.daily_traffic
                                            iceberg.gold.status_code_summary
                                            iceberg.gold.server_performance
                                            iceberg.gold.hourly_traffic
```

Bronze is only read. Silver and Gold are built with `MERGE`/`DELETE` statements
that are safe to run again. No table is ever dropped or truncated.

## 1. SQL layout and how to run it

| File | Purpose |
|---|---|
| `sql/run_sql.sh` | Runs SQL files through `docker exec csc5355-trino trino`. Replaces `${BRONZE_TABLE}`, `${SILVER_SCHEMA}` and `${GOLD_SCHEMA}`; defaults are the production tables. Stops at the first error. |
| `sql/bronze/01_inspect_bronze.sql` | Read-only Bronze checks: events per operation, Kafka-coordinate uniqueness and gaps, latest events. |
| `sql/silver/00_create_silver.sql` | Creates the Silver schema and its two tables (`IF NOT EXISTS`). |
| `sql/silver/01_quarantine_invalid_events.sql` | Adds every new invalid or duplicate Bronze event to the quarantine table. |
| `sql/silver/02_merge_current_state.sql` | Applies the latest valid event per `id` to `silver.access_logs` with one `MERGE`. |
| `sql/silver/03_validate_silver.sql` | Read-only: 8 PASS/FAIL checks against an independent recalculation, plus counts per rejection reason. |
| `sql/gold/00_create_gold.sql` | Creates the Gold schema and its four tables (`IF NOT EXISTS`). |
| `sql/gold/01_refresh_gold.sql` | Refreshes each Gold table from Silver (`MERGE` upsert, then `DELETE` of groups that no longer exist). |
| `sql/gold/02_validate_gold.sql` | Read-only: 7 checks comparing Gold with an independently written aggregation of Silver. |
| `sql/tests/phase3_harness_setup.sql` | Test harness: copies Bronze into `iceberg.phase3_test` and adds crafted duplicate, late and invalid events to the copy. |
| `sql/tests/phase3_harness_assert.sql` | Test harness assertions (T4, T5 and the data-quality rules). |

Run from the repository root, in a shell that can reach Docker (on this machine,
WSL Ubuntu):

```bash
# Silver: create (first time only), quarantine, merge, validate
bash sql/run_sql.sh sql/silver/00_create_silver.sql sql/silver/01_quarantine_invalid_events.sql \
                    sql/silver/02_merge_current_state.sql sql/silver/03_validate_silver.sql
# Gold: create (first time only), refresh, validate
bash sql/run_sql.sh sql/gold/00_create_gold.sql sql/gold/01_refresh_gold.sql sql/gold/02_validate_gold.sql
```

The order matters: quarantine (01) before merge (02), and Silver before Gold.
Each run reprocesses the whole Bronze log, so a run that is repeated or
interrupted gives the same result as a single run.

## 2. Silver design

### 2.1 Tables

`iceberg.silver.access_logs`: one row per live source record.

| Column | Notes |
|---|---|
| `id` (NOT NULL) | Primary key of `public.access_logs`. |
| `event_id`, `ip_address`, `method`, `endpoint`, `status_code`, `response_time_ms`, `server_id` | Business columns from the latest valid `after` image. `server_id` stays NULL for records written before the column existed; it is never filled in. |
| `created_at` `timestamp(6)` | Converted from Debezium's microsecond epoch (UTC). |
| `cdc_op`, `cdc_lsn`, `cdc_tx_id`, `cdc_source_ts` | Lineage: which CDC event produced the row. |
| `kafka_topic`, `kafka_partition`, `kafka_offset` | Lineage: the exact Bronze/Kafka record. |
| `silver_updated_at` | When the row was last written by Silver. |

`iceberg.silver.access_logs_quarantine`: one row per rejected Bronze event,
keyed by its Kafka coordinates (topic, partition, offset). It stores
`record_id`, `event_id`, `cdc_op`, `cdc_lsn`, `cdc_tx_id`, the reasons
(`dq_reasons array(varchar)`), the raw `before` and `after` images as JSON, and
`quarantined_at`. No invalid event is dropped without a record: an event is
either applied (or superseded) in Silver, or recorded here.

Storage: Parquet with ZSTD compression, Iceberg format v2. The tables are
unpartitioned; `access_logs` is sorted by `id`. With a
few thousand rows at most, partitioning would only produce many small files.
Bronze, the large append-only log, is the table partitioned by day.

### 2.2 Data-quality rules (`01_quarantine_invalid_events.sql`)

| Reason | Rule |
|---|---|
| `invalid_cdc_op` | `op` is NULL or not one of `c`, `u`, `d`, `r`. |
| `missing_id` | No record id (`before.id` for deletes, otherwise `after.id`, falling back to `before.id`). |
| `missing_source_lsn` | `source.lsn` is NULL (the event cannot be ordered). |
| `missing_after_image` | `c`/`u`/`r` event without an `after` image. |
| `missing_event_id` | `c`/`u`/`r` with an empty or NULL `event_id`. |
| `invalid_http_method` | `method` is not one of GET, POST, PUT, PATCH, DELETE, HEAD, OPTIONS. |
| `invalid_http_status_code` | `status_code` is NULL or outside 100–599. |
| `negative_response_time` | `response_time_ms < 0`. |
| `missing_timestamp` | `created_at` is NULL or ≤ 0 (see limitation 1). |
| `duplicate_event` | A second (or later) delivery of the same `(record id, LSN, op)`. The earliest delivery (by Kafka timestamp, partition, offset) is kept. |

One event can have several reasons. The `MERGE` inserts only events whose Kafka
coordinates are not yet in the quarantine table, so reruns add nothing.

### 2.3 Ordering: which event is the latest

Several events can share an LSN, so the LSN alone cannot fully order them:
- all rows of the initial snapshot (`op = 'r'`) carry the same LSN;
- a redelivered event carries the same LSN as the original.

Silver therefore ranks the valid events of each `id` by, in order:

1. `source.lsn` (PostgreSQL commit order, the main key);
2. operation rank: snapshot reads (`r`) before live changes (`c`/`u`/`d`) at the same LSN;
3. `source.ts_us` (source commit time);
4. `ts_us` (Debezium processing time);
5. `_kafka_ts`, `_kafka_partition`, `_kafka_offset` (Kafka delivery order; a final tie-breaker that is always unique).

The event ranked first is the record's state:
- `c`, `u` or `r`: the `after` image is the current row.
- `d`: the record must not be in Silver.

### 2.4 Applying the state (`02_merge_current_state.sql`)

Each run recomputes the latest valid event for every `id` from the whole Bronze
log (excluding quarantined events) and applies it with one atomic `MERGE`:

- matched and the latest event is `d` → `DELETE`;
- matched, the latest event is not `d`, its LSN is ≥ the stored LSN, and it is a
  different Kafka record → `UPDATE` (so a rerun updates nothing);
- not matched and not `d` → `INSERT`.

How this handles the required cases:

| Case | Behaviour |
|---|---|
| Duplicate delivery | The copy is quarantined as `duplicate_event`; the original is used. Silver keeps one row per `id` (Iceberg MERGE fails rather than matching two source rows to one target). |
| Late-arriving older event | Ordering uses the LSN, not arrival time, so an event with an older LSN that arrives later never wins. The `UPDATE` also requires `LSN >= stored LSN`. |
| Late older update after a delete | The `d` event has the newest LSN and stays the latest, so the record is not resurrected. |
| Invalid latest event | It is quarantined and excluded, so the record keeps its last valid state (record B in the tests). |
| Rerun / interrupted run | The full recompute plus the "different Kafka record" condition makes the MERGE a no-op on a rerun. Iceberg commits each statement atomically, so a failed run leaves the previous state. |

### 2.5 Validation (`03_validate_silver.sql`)

It recalculates the expected state independently with `max_by(..., ROW(<same ordering>))`
instead of `row_number()`, and checks:

| Check | Meaning |
|---|---|
| `silver_primary_key_unique` | One row per `id`. |
| `silver_equals_latest_valid_state` | Silver = independent recalculation (both directions). |
| `deleted_records_absent_from_silver` | No `id` whose latest valid event is `d`. |
| `no_quarantined_event_in_silver` | No Silver row comes from a quarantined event. |
| `silver_rows_pass_dq_rules` | Every Silver row passes all data-quality rules. |
| `silver_values_match_source_event` | Every Silver value equals the Bronze event it cites. |
| `quarantine_one_row_per_event` | No Kafka record is quarantined twice. |
| `every_bronze_event_valid_or_quarantined` | Accounting: every Bronze event is either valid or quarantined. |

## 3. Gold design

All Gold tables are aggregated from `iceberg.silver.access_logs`, the current
state, so updated records count once with their latest values and deleted
records do not count at all. Records with no `server_id` (records written
before the column existed) are grouped under the label `unknown`. That is a
group label only; Silver keeps NULL.

| Table | Grain | Measures |
|---|---|---|
| `daily_traffic` | `request_date` × `method` | `request_count`, `day_total_requests` |
| `status_code_summary` | `status_code` | `status_class` (informational / success / redirect / client_error / server_error), `request_count`, `pct_of_requests` (4 decimals) |
| `server_performance` | `request_date` × `server_id` | `request_count`, avg (4 decimals) / min / max `response_time_ms`, `server_error_count` (5xx) |
| `hourly_traffic` | `request_hour` × `server_id` | `request_count`, `avg_response_time_ms` |

Each table also has a `refreshed_at` column. Storage: Parquet with ZSTD, Iceberg
v2, unpartitioned, sorted by the first key column (`request_date`,
`status_code` or `request_hour`).
The tables are small summaries, so partitioning would only fragment them.

Refresh (`01_refresh_gold.sql`): for each table, a `MERGE` that inserts new
groups and updates a group only if one of its values changed, then a `DELETE`
of groups that no longer exist in Silver. A refresh with no Silver change
modifies 0 rows.

Validation (`02_validate_gold.sql`): it recomputes every table from Silver with
different SQL (`sum(1)`, `sum(IF(...))`, `sum()/count()` instead of `count(*)`,
`count_if`, `avg`), then compares the result with `EXCEPT` in both directions.
It also checks the status classes, that the percentages sum to 100, and that
every Gold table's total equals the Silver row count.

## 4. Test harness

Duplicate deliveries, late-arriving older events and malformed events cannot
be produced safely through the live pipeline: doing so would mean replaying
Kafka or changing Debezium, both forbidden. The harness therefore:

1. Copies production Bronze into `iceberg.phase3_test.bronze_cdc`. The copy is
   created once; production Bronze is only read.
2. Appends 7 crafted events to the copy (Kafka offsets ≥ 1000001, i.e. delivered last):

| Event | Description | Expected |
|---|---|---|
| H1 | Exact duplicate of record B's (id 9) INSERT | quarantined `duplicate_event` |
| H2 | Exact duplicate of record 7's DELETE | quarantined `duplicate_event` |
| H3 | Update of record C (id 10) to status 418 with an older LSN than C's real update | valid, but must not overwrite 302 |
| H4 | Update of record A (id 8) with an LSN older than A's DELETE | must not bring A back |
| H5 | Operation type `x` for record D | quarantined `invalid_cdc_op` |
| H6 | New record 900001 without an `event_id` | quarantined `missing_event_id` |
| H7 | Event without a record id | quarantined `missing_id` |

3. Runs the **unchanged** Silver scripts against the copy:
   ```bash
   bash sql/run_sql.sh sql/tests/phase3_harness_setup.sql
   BRONZE_TABLE=iceberg.phase3_test.bronze_cdc SILVER_SCHEMA=iceberg.phase3_test \
     bash sql/run_sql.sh sql/silver/00_create_silver.sql sql/silver/01_quarantine_invalid_events.sql \
                         sql/silver/02_merge_current_state.sql sql/silver/03_validate_silver.sql
   BRONZE_TABLE=iceberg.phase3_test.bronze_cdc SILVER_SCHEMA=iceberg.phase3_test \
     bash sql/run_sql.sh sql/tests/phase3_harness_assert.sql
   ```
4. Asserts the following:
   - The harness Silver is identical to production Silver, because none of the crafted events may change the state.
   - The harness quarantine holds exactly the production quarantine plus 5 events.

The harness tables live in `iceberg.phase3_test`, away from production. The
assertions compare against production Silver, so run them after the
production Silver refresh, on the same Bronze contents. If Bronze has changed
since the copy was made, the harness Silver and production Silver can differ.

## 5. Test results (2026-12-10)

### Test data

**Controlled test records in PostgreSQL** (tag `phase3-20261210T163211Z`):

| Record | id | Initial values |
|---|---|---|
| A | 8 | GET, 200, srv-01 |
| B | 9 | POST, 201, srv-01 |
| C | 10 | GET, 301, srv-02 |
| D | 11 | PUT, 503, srv-02 |
| Q1 | 12 | FETCH, 999, response time −5 (invalid) |
| Q2 | 13 | `created_at` NULL (invalid) |

**Changes applied afterwards:**

| Change | Effect |
|---|---|
| Update A | 404, 55 ms, srv-02 |
| Update C | 302 |
| Update B | status 0 (invalid) |
| Delete A | removes record 8 |

**Bronze at test time:**
- 21 events at Kafka offsets 0–20: 5 `r`, 8 `c`, 5 `u`, 3 `d`.
- Includes the Phase 2 test record 7 (insert, update, delete).

### Results

| Test | Evidence | Result |
|---|---|---|
| T1 INSERT creates one row | Record A: 1 Silver row, `cdc_op c`, LSN 28085720, Kafka offset 11. | PASS |
| T2 UPDATE modifies the row | Record A → 404 / 55 ms / srv-02 (`u`, LSN 28090160, tx 1951, offset 17), still 1 row. Record C → 302 (`u`, LSN 28092712, tx 1952). Record B's status-0 update (offset 19, tx 1953) quarantined as `invalid_http_status_code`; B keeps 201 (`c`, LSN 28088144). | PASS |
| T3 DELETE removes the row | `d` event for id 8 (offset 20, LSN 28093416, tx 1954) → 0 Silver rows for id 8. Silver = ids 1–5, 9, 10, 11. Record 7 (deleted in Phase 2) also absent. | PASS |
| T4 duplicates do not duplicate | H1 and H2 quarantined `duplicate_event`; record B still 1 row from offset 12. | PASS |
| T5 late older events lose | H3: C stays 302 (from offset 18), H3 not quarantined (it is valid, only older). H4: id 8 stays absent. | PASS |
| Data quality (harness) | H5 `invalid_cdc_op`, H6 `missing_event_id` (id 900001 not in Silver), H7 `missing_id`. Harness Silver = production Silver; harness quarantine = 3 + 5 = 8. | PASS (11/11 assertions) |
| T6 Gold = independent Silver aggregation | 7/7 validation checks PASS. Spot check by hand: legacy rows avg (120+250+90+180+850)/5 = 298.0; srv-02 avg (15+900)/2 = 457.5; totals = 8 = Silver rows. | PASS |
| T7 Bronze unchanged | See below. | PASS |
| Idempotency | Rerunning the Silver scripts: 0 rows quarantined, 0 rows merged (production and harness). Rerunning the Gold refresh: 0 rows merged, 0 deleted, validation still PASS. | PASS |

Silver validation (`03_validate_silver.sql`): 8/8 PASS after every run
(production, after T2, after T3, and on the harness).

**Production quarantine** (no silent discards):

| Offset | Record | Reasons |
|---|---|---|
| 15 | Q1 (id 12) | `invalid_http_method`, `invalid_http_status_code`, `negative_response_time` |
| 16 | Q2 (id 13) | `missing_timestamp` |
| 19 | B's update (id 9) | `invalid_http_status_code` |

**T7 evidence (Bronze preservation):**

| Check | Result |
|---|---|
| Snapshots | 5 snapshots: 8 → 11 → 17 → 20 → 21 total records. Each is an `append` with the previous one as parent, no deleted records, 0 delete files, all written by `iceberg-sink-bronze-access-logs-0`. Phase 3 SQL wrote nothing to Bronze. |
| Every earlier snapshot is contained in the current table | 0 rows missing or changed for each snapshot. The first two snapshots predate `server_id` and were compared on their original columns; their `server_id` is still NULL (not filled in). |
| Rows and Kafka coordinates | Current Bronze: 21 rows, 21 distinct Kafka coordinates, offsets 0–20 with no gap; topic end offset 21; sink consumer lag 0. |
| Files | 5 Parquet data files in the table, all present in object storage. |
| Raw Phase 1 table | `iceberg.raw.access_logs` still has 1158 rows. |

**Sink incident during testing:**
- Before T2, the Iceberg sink task failed, see limitation 2.
- One restart of the task (approved) recovered it. The pending data file was committed exactly once (snapshot `5695531129630500156`, 1 file, 3 records, no duplicates).
- The sink stayed RUNNING for the rest of the tests.

## 6. Known limitations

1. **NULL `created_at` arrives as 0.**
   - Cause: the column has a database default, so Debezium's schema gives it a default of 0, and the JSON converter (`replace.null.with.default=true`, the default) replaces NULL with that 0.
   - Current handling: Silver treats `created_at <= 0` as `missing_timestamp`.
   - Fix: set `value.converter.replace.null.with.default=false` on the Debezium connector. That is a Debezium change, not applied without approval.
2. **Iceberg sink coordinator failure.**
   - At 16:38:43 UTC the sink coordinator's Kafka transaction failed with `InvalidTxnStateException`. The broker logged a transaction already in `COMPLETE_COMMIT` state receiving another `COMMIT` marker, and the task failed with `NotRunningException: Coordinator unexpectedly terminated`.
   - It happened during a timed-out empty commit.
   - Likely cause (not proven): the broker uses transaction protocol v2 (`transaction.version=2`).
   - Recovery: restarting task 0 replays the control topic and commits pending files. No data was lost or duplicated.
   - The sink still times out on empty commits every cycle (worker replies arrive about 60 s late), so the failure may recur.
3. **Full recompute.**
   - Each Silver run reads the whole Bronze log. That is simple and makes reruns safe, but the cost grows with Bronze.
   - For large volumes, the next step is an incremental watermark (for example on the snapshot id or LSN) or Iceberg incremental reads.
4. **Quarantine is permanent.**
   - A quarantined event stays excluded even if the rules change later. Reprocessing it would need a deliberate, documented change to the quarantine table.
5. **Small CDC dataset.**
   - Silver holds 8 rows: 5 rows from the initial snapshot plus the test records.
   - The 1,158 rows in `iceberg.raw.access_logs` (Phase 1 path) are not part of the CDC path, and the CSV was not replayed.
6. **`server_id` is NULL for older records.**
   - Records written before the column was added (2026-12-10) have no server, and none was invented. Gold groups them as `unknown`.
7. **In-memory Iceberg REST catalog.**
   - The `silver`, `gold` and `phase3_test` table pointers, like `bronze`, would be lost if the catalog container restarted. The data files stay in object storage.
8. **Test data in the source.**
   - The Phase 3 test records (ids 9–13) and the harness namespace `iceberg.phase3_test` were left in place as evidence.
9. **Plaintext credentials** (from earlier phases).
   - Credentials are stored in plaintext in `kafka-connect/config/postgres-connector.json` and `trino/catalog/iceberg.properties`.
