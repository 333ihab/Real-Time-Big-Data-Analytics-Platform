-- Bronze is created and written only by the Iceberg Kafka Connect sink
-- (connector iceberg-sink-bronze-access-logs, see docs/phase2-iceberg-bronze-sink.md).
-- These are read-only inspection queries.

-- Event counts per CDC operation
SELECT op, count(*) AS events
FROM ${BRONZE_TABLE}
GROUP BY op
ORDER BY op;

-- Kafka coordinates must be unique and gap-free per partition
SELECT _kafka_topic, _kafka_partition,
       count(*) AS events,
       count(DISTINCT _kafka_offset) AS distinct_offsets,
       min(_kafka_offset) AS min_offset,
       max(_kafka_offset) AS max_offset
FROM ${BRONZE_TABLE}
GROUP BY _kafka_topic, _kafka_partition;

-- Latest events with their CDC metadata
SELECT _kafka_offset, op,
       coalesce(after.id, before.id) AS record_id,
       after.event_id, after.server_id, after.method, after.status_code,
       source.lsn, source.txId, source.sequence
FROM ${BRONZE_TABLE}
ORDER BY _kafka_partition, _kafka_offset DESC
LIMIT 20;
