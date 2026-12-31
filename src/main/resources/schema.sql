CREATE TABLE IF NOT EXISTS received_records (
 id INTEGER PRIMARY KEY,
 topic TEXT NOT NULL,
 partition_number INTEGER NOT NULL,
 record_offset INTEGER NOT NULL,
 message_key TEXT,
 raw_payload TEXT,
 received_at TEXT NOT NULL,
 status TEXT NOT NULL CHECK(status IN ('ACCEPTED','DUPLICATE','LEGACY_DEMO','REJECTED')),
 reason TEXT NOT NULL DEFAULT '',
 event_id TEXT,
 UNIQUE(topic, partition_number, record_offset)
);
CREATE TABLE IF NOT EXISTS business_events (
 event_id TEXT PRIMARY KEY,
 fingerprint TEXT NOT NULL,
 event_type TEXT NOT NULL CHECK(event_type IN ('ProductCreated','ProductUpdated','ProductDeleted')),
 occurred_at TEXT NOT NULL,
 aggregate_id TEXT NOT NULL,
 payload_json TEXT NOT NULL,
 received_record_id INTEGER NOT NULL UNIQUE REFERENCES received_records(id)
);
CREATE TABLE IF NOT EXISTS price_history (
 event_id TEXT PRIMARY KEY REFERENCES business_events(event_id),
 product_id TEXT NOT NULL,
 occurred_at TEXT NOT NULL,
 old_price TEXT,
 new_price TEXT
);
CREATE INDEX IF NOT EXISTS price_history_product ON price_history(product_id);
CREATE VIEW IF NOT EXISTS event_type_counts AS
 SELECT event_type, count(*) AS event_count FROM business_events GROUP BY event_type;
CREATE VIEW IF NOT EXISTS receipt_status_counts AS
 SELECT status, count(*) AS record_count FROM received_records GROUP BY status;
