CREATE TABLE analytics_schema_history (
 version INTEGER PRIMARY KEY,
 checksum TEXT NOT NULL,
 applied_at TEXT NOT NULL
);
CREATE TABLE domain_events (
 event_id TEXT PRIMARY KEY,
 schema_version INTEGER NOT NULL CHECK(schema_version >= 1),
 source TEXT NOT NULL,
 event_type TEXT NOT NULL,
 aggregate_type TEXT NOT NULL,
 aggregate_id TEXT NOT NULL,
 occurred_at TEXT NOT NULL,
 payload_json TEXT NOT NULL,
 fingerprint TEXT NOT NULL,
 fingerprint_version TEXT NOT NULL,
 received_record_id INTEGER NOT NULL UNIQUE REFERENCES received_records(id)
);
CREATE INDEX domain_events_aggregate ON domain_events(source,aggregate_type,aggregate_id);
CREATE TABLE receipt_domains (
 received_record_id INTEGER PRIMARY KEY REFERENCES received_records(id),
 source TEXT NOT NULL
);
