# dbt analytics project (Phase 4)

dbt models that build the analytics marts from the Silver Iceberg table through
Trino. The marts reproduce the Gold tables of the Phase 3 SQL pipeline
(`sql/gold/01_refresh_gold.sql`), with tests, documentation and lineage.

```
source silver.access_logs ─► stg_access_logs ─┬► int_daily_traffic      ─► mart_daily_traffic
 (built by sql/silver)        (view)          ├► int_status_codes       ─► mart_status_code_summary
                                              ├► int_server_performance ─► mart_server_performance
                                              └► int_hourly_traffic     ─► mart_hourly_traffic
                                                 (views)                   (Iceberg tables)
```

dbt only **reads** the Silver tables and the Phase 3 Gold tables. It never writes
to `bronze`, `silver` or the existing `gold.*` tables.

## Versions

| Component | Version |
|---|---|
| Python | 3.12 (dbt does not support the machine's default Python 3.15) |
| dbt-core | 1.12.8 |
| dbt-trino | 1.12.0 (uses the `trino` client 0.340.0) |
| Trino | 484 |

dbt prints a notice that "dbt v2" exists. This project uses dbt Core v1, which is
what the dbt-trino adapter supports.

## Setup (Windows, from the repository root)

```powershell
# one-time: dedicated virtual environment (ignored by git)
& "$env:LOCALAPPDATA\Programs\Python\Python312\python.exe" -m venv dbt_project\.venv
dbt_project\.venv\Scripts\python.exe -m pip install -r dbt_project\requirements.txt

cd dbt_project
$env:DBT_SEND_ANONYMOUS_USAGE_STATS = "false"   # optional
.venv\Scripts\dbt.exe debug
```

## Connection and credentials

`profiles.yml` lives in this folder (dbt finds it in the working directory). It
contains **no secrets**: every setting comes from an environment variable with a
local default.

| Variable | Default | Meaning |
|---|---|---|
| `TRINO_HOST` | `localhost` | Trino coordinator (published by `compose.yaml` on port 8080) |
| `TRINO_PORT` | `8080` | |
| `TRINO_USER` | `dbt` | Trino user name. Trino has no authentication in this project. |
| `TRINO_CATALOG` | `iceberg` | Iceberg catalog |
| `DBT_DEV_SCHEMA` | `dbt_dev` | Schema of the dev target |

If Trino authentication is enabled later, read the password with
`{{ env_var('TRINO_PASSWORD') }}` in `profiles.yml`; never write the value itself.

## Targets and schemas

| Target | Staging / intermediate (views) | Marts (tables) |
|---|---|---|
| `dev` (default) | `iceberg.dbt_dev` | `iceberg.dbt_dev` |
| `prod` | `iceberg.dbt_staging`, `iceberg.dbt_intermediate` | `iceberg.gold.mart_*` |

The `generate_schema_name` macro routes the models to these schemas. Dev runs never
write into the `gold` schema. The prod marts use new names (`mart_*`), so they
sit next to the Phase 3 Gold tables without replacing them.

## Commands

```powershell
cd dbt_project
.venv\Scripts\dbt.exe debug                  # connection check
.venv\Scripts\dbt.exe parse                  # project validation
.venv\Scripts\dbt.exe run                    # build models (dev)
.venv\Scripts\dbt.exe test                   # 62 tests
.venv\Scripts\dbt.exe build                  # run + test in DAG order
.venv\Scripts\dbt.exe test --exclude tag:gold_parity   # skip the comparison with the SQL Gold tables
.venv\Scripts\dbt.exe docs generate          # docs + lineage (target/index.html)
.venv\Scripts\dbt.exe docs serve --port 8081 # browse docs (Trino already uses 8080)
.venv\Scripts\dbt.exe run --target prod      # publish to gold.mart_* (done 2026-12-10)
```

Silver must be refreshed first (`sql/silver/*.sql`). dbt does not run the Silver
pipeline.

## Models

| Model | Materialisation | Content |
|---|---|---|
| `stg_access_logs` | view | Silver records, standardised:<br>• blank IP and endpoint become NULL<br>• adds `status_class`, `is_server_error`<br>• adds `server_label` (`server_id` or `unknown`)<br>• adds `request_date` and `request_hour`<br>No rows are filtered. |
| `int_daily_traffic` | view | Requests per date and method, plus the day's total. |
| `int_status_codes` | view | Requests per status code, with class and percentage (4 decimals). |
| `int_server_performance` | view | Count, avg (4 decimals) / min / max response time and 5xx errors per date and server. |
| `int_hourly_traffic` | view | Count and avg response time per hour and server. |
| `mart_*` (4) | Iceberg table (Parquet, ZSTD, format v2, sorted by the first key) | The published contract: same columns and types as the matching `gold.*` table, plus `refreshed_at`. |

Business logic lives in one place:

| Logic | Where |
|---|---|
| Status class, method list, status-code range | Macros in `macros/access_log_rules.sql` and variables in `dbt_project.yml`. The same rules as the Silver quarantine step. |
| Aggregations | Intermediate models |
| Final types and build timestamp | Marts |

**Materialisation:** the marts use `on_table_exists: replace`, i.e. Trino
`CREATE OR REPLACE TABLE`:
- each run is one atomic Iceberg commit on the same table, with no DROP and no rename;
- earlier versions stay available through time travel;
- a rerun gives the same rows, with no duplicates; only `refreshed_at` changes.

## Tests (62)

**Schema tests (`models/schema.yml`):**

| Test | Applied to |
|---|---|
| `not_null` | Keys and measures |
| `unique` | `id` in Silver and staging; `status_code` in the status models |
| `accepted_values` | HTTP methods (the shared variable), `cdc_op` in Silver (`c`/`u`/`r`), status classes |
| `relationships` | Mart keys (method, status code, server) must exist in `stg_access_logs` |
| `unique_combination_of_columns` | The grain of every intermediate model and mart. A generic test in `tests/generic/`, so no package is needed. |

**Custom SQL tests (`tests/`):**

| Test | Checks |
|---|---|
| `assert_silver_no_negative_response_times` | Quarantine rule `negative_response_time` (Silver and staging) |
| `assert_silver_valid_http_status_codes` | Quarantine rule `invalid_http_status_code`, 100–599 (Silver and staging) |
| `assert_silver_no_duplicate_ids` | One Silver row per id |
| `assert_silver_rows_pass_quarantine_rules` | Every Silver row passes every row-level quarantine rule (shared macro) |
| `assert_valid_aggregation_results` | Each day's total = sum of its methods; counts > 0; percentages in 0–100 and summing to 100; status class matches the code; min ≤ avg ≤ max; 5xx ≤ count; hourly totals = server_performance totals per day |
| `assert_gold_totals_match_silver` | Every mart's total = number of Silver rows |
| `assert_marts_match_sql_gold` (tag `gold_parity`) | Each mart equals the Phase 3 SQL Gold table (all columns except `refreshed_at`, both directions). Valid only when both were built from the same Silver data: run `sql/gold/01_refresh_gold.sql` after a Silver change. |

## Verification (2026-12-10, dev target)

**dbt commands:**

| Command | Result |
|---|---|
| `dbt debug` | All checks passed |
| `dbt parse` | OK |
| `dbt run` | PASS=9 |
| `dbt test` | PASS=62 |
| `dbt docs generate` | Catalog of 9 models and 6 sources |

Lineage in the manifest: `silver.access_logs` → `stg_access_logs` → `int_*` → `mart_*`.

**Trino comparison, run outside dbt:**

| Mart | Rows (dbt / SQL Gold) | Only in dbt / only in Gold |
|---|---|---|
| daily_traffic | 6 / 6 | 0 / 0 |
| status_code_summary | 6 / 6 | 0 / 0 |
| server_performance | 3 / 3 | 0 / 0 |
| hourly_traffic | 3 / 3 | 0 / 0 |

- Column types are identical to the SQL Gold tables (0 mismatches).

**Second `dbt run` and `dbt test`:**
- PASS=9 and PASS=62 again.
- Each mart got exactly one new snapshot of the same table, with the same row count and no duplicate keys.
- The SQL Gold tables' snapshot ids did not change.

## Production run (2026-12-10, prod target)

Commands: `dbt run --target prod` (PASS=9), then `dbt test --target prod` (PASS=62).
The compiled tests reference the prod relations (`iceberg.gold.mart_*`).

| Check (verified with Trino SQL outside dbt) | Result |
|---|---|
| New objects | Exactly 9 added: `gold.mart_daily_traffic`, `gold.mart_status_code_summary`, `gold.mart_server_performance` and `gold.mart_hourly_traffic` (Iceberg tables, Parquet/ZSTD, v2, sorted, 1 snapshot each), plus the views `dbt_staging.stg_access_logs` and `dbt_intermediate.int_*` (4). |
| Existing Gold tables unchanged | All 8 snapshots of the 4 SQL Gold tables are identical before and after: same ids, same commit times. Current snapshots: daily_traffic `3652354645217697951`, status_code_summary `9030967099858149526`, server_performance `8537086870002483083`, hourly_traffic `8122306135908848464`. Row checksums of all columns, including `refreshed_at`, are identical. |
| Marts = SQL Gold | Rows 6/6, 6/6, 3/3, 3/3; 0 rows differ in either direction on every column except `refreshed_at` (the dbt build time, by design). |
| No duplicates | Distinct keys = rows in every mart. |
| No unintended schema changes | Mart columns have the same names, positions and types as the matching Gold table. The column definitions of every Bronze, Silver and Gold table (65 columns) are identical before and after. |
| Queryable | All 9 prod models answer `SELECT count(*)` through Trino (stg 8 rows; int/mart 6, 6, 3, 3). |

Prod mart contents (Silver = 8 records):

| Mart | Rows |
|---|---|
| `mart_daily_traffic` | 2026-12-09: DELETE 1, GET 3, POST 1 (day total 5)<br>2026-12-10: GET 1, POST 1, PUT 1 (day total 3) |
| `mart_status_code_summary` | 200 ×2 and 201 ×2 (success, 25 % each)<br>302 (redirect)<br>404 (client_error)<br>500 and 503 (server_error)<br>12.5 % each for the last four |
| `mart_server_performance` | 2026-12-09 `unknown`: 5 requests, avg 298.0, min 90, max 850, one 5xx<br>2026-12-10 `srv-01`: 1 request, 120 ms, no 5xx<br>2026-12-10 `srv-02`: 2 requests, avg 457.5, min 15, max 900, one 5xx |
| `mart_hourly_traffic` | 2026-12-09 20:00 `unknown`: 5 requests, avg 298.0<br>2026-12-10 16:00 `srv-01`: 1 request, avg 120.0<br>2026-12-10 16:00 `srv-02`: 2 requests, avg 457.5 |

## Limitations

- **Silver is small.** It has 8 rows: 5 rows from the initial snapshot plus the Phase 3 test records. The 1,158 rows of `iceberg.raw.access_logs` (Phase 1 path) are not in the CDC/Silver path and are not merged.
- **In-memory catalog.** The Iceberg REST catalog keeps its pointers in memory. The `dbt_dev`, `dbt_staging` and `dbt_intermediate` schemas and the `gold.mart_*` tables would disappear from the catalog if that container restarted; `dbt run` (or `dbt run --target prod`) recreates them from Silver.
- **`refreshed_at` behaves differently.** It is the dbt build time for every row. The SQL Gold refresh updates it only for rows whose values changed.
- **The Gold parity test needs refreshed Gold.** `assert_marts_match_sql_gold` fails if the SQL Gold tables are stale relative to Silver. Exclude it with `--exclude tag:gold_parity` once the marts replace the SQL Gold tables.
