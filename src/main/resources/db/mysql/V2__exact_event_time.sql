-- Derived metadata: original canonical payloads/fingerprints remain unchanged.
ALTER TABLE domain_events ADD COLUMN occurred_epoch_second BIGINT NULL;
ALTER TABLE domain_events ADD COLUMN occurred_nano INT NULL CHECK(occurred_nano BETWEEN 0 AND 999999999);
CREATE INDEX domain_events_time ON domain_events(occurred_epoch_second,occurred_nano,received_record_id);
CREATE INDEX domain_events_source_time ON domain_events(source,occurred_epoch_second,occurred_nano);
