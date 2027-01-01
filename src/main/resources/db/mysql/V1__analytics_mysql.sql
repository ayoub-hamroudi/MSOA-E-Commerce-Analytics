-- New MySQL database only. Never apply to a historical SQLite file.
CREATE TABLE received_records ( id BIGINT AUTO_INCREMENT PRIMARY KEY, topic VARCHAR(249) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, partition_number INT NOT NULL, record_offset BIGINT NOT NULL, message_key LONGTEXT, raw_payload LONGTEXT, received_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, status VARCHAR(64) NOT NULL CHECK(status IN ('ACCEPTED','DUPLICATE','LEGACY_DEMO','REJECTED')), reason VARCHAR(256) NOT NULL DEFAULT '', event_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin, UNIQUE(topic, partition_number, record_offset) ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE business_events ( event_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY, fingerprint CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, event_type VARCHAR(64) NOT NULL CHECK(event_type IN ('ProductCreated','ProductUpdated','ProductDeleted')), occurred_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, aggregate_id VARCHAR(128) NOT NULL, payload_json LONGTEXT NOT NULL, received_record_id BIGINT NOT NULL UNIQUE ,
 FOREIGN KEY (received_record_id) REFERENCES received_records(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE price_history ( event_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY, product_id VARCHAR(128) NOT NULL, occurred_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, old_price LONGTEXT, new_price LONGTEXT ,
 FOREIGN KEY (event_id) REFERENCES business_events(event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE analytics_schema_history ( version INT PRIMARY KEY, checksum CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, applied_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE domain_events ( event_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY, schema_version INT NOT NULL CHECK(schema_version >= 1), source VARCHAR(64) NOT NULL, event_type VARCHAR(64) NOT NULL, aggregate_type VARCHAR(64) NOT NULL, aggregate_id VARCHAR(128) NOT NULL, occurred_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, payload_json LONGTEXT NOT NULL, fingerprint CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, fingerprint_version VARCHAR(64) NOT NULL, received_record_id BIGINT NOT NULL UNIQUE ,
 FOREIGN KEY (received_record_id) REFERENCES received_records(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE receipt_domains ( received_record_id BIGINT PRIMARY KEY, source VARCHAR(64) NOT NULL ,
 FOREIGN KEY (received_record_id) REFERENCES received_records(id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE auth_observations ( event_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY NOT NULL, event_type VARCHAR(64) NOT NULL CHECK(event_type IN ('UserRegistered','UserCreated','LoginSucceeded','LoginFailed')), user_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin, attempt_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin, occurred_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, outcome VARCHAR(64) NOT NULL CHECK(outcome IN ('REGISTERED','SUCCEEDED','FAILED')), CHECK((event_type IN ('UserRegistered','UserCreated') AND outcome='REGISTERED' AND user_id IS NOT NULL AND attempt_id IS NULL) OR (event_type='LoginSucceeded' AND outcome='SUCCEEDED' AND user_id IS NOT NULL AND attempt_id IS NULL) OR (event_type='LoginFailed' AND outcome='FAILED' AND user_id IS NULL AND attempt_id IS NOT NULL)) ,
 FOREIGN KEY (event_id) REFERENCES domain_events(event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE order_observations ( event_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY NOT NULL, order_id VARCHAR(128) NOT NULL, event_type VARCHAR(64) NOT NULL CHECK(event_type IN ('OrderCreated','OrderCancelled','OrderStatusChanged')), previous_status VARCHAR(64) CHECK(previous_status IN ('PENDING_PAYMENT','PAID','SHIPPED','DELIVERED','CANCELLED')), status VARCHAR(64) NOT NULL CHECK(status IN ('PENDING_PAYMENT','PAID','SHIPPED','DELIVERED','CANCELLED')), total LONGTEXT NOT NULL, standalone INT NOT NULL CHECK(standalone IN (0,1)), change_origin VARCHAR(64) NOT NULL CHECK(change_origin IN ('CREATE','STATUS_PATCH','CANCEL_ROUTE')), occurred_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, quality_issues VARCHAR(1024) NOT NULL, received_record_id BIGINT NOT NULL UNIQUE, CHECK((event_type='OrderCreated' AND previous_status IS NULL AND status='PENDING_PAYMENT' AND change_origin='CREATE') OR (event_type='OrderCancelled' AND previous_status IN ('PENDING_PAYMENT','PAID') AND status='CANCELLED' AND change_origin IN ('STATUS_PATCH','CANCEL_ROUTE')) OR (event_type='OrderStatusChanged' AND change_origin='STATUS_PATCH' AND ((previous_status='PENDING_PAYMENT' AND status='PAID') OR (previous_status='PAID' AND status='SHIPPED') OR (previous_status='SHIPPED' AND status='DELIVERED')))) ,
 FOREIGN KEY (received_record_id) REFERENCES received_records(id),
 FOREIGN KEY (event_id) REFERENCES domain_events(event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE shipping_observations ( event_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY NOT NULL, shipment_id VARCHAR(128) NOT NULL, order_id VARCHAR(128) NOT NULL, event_type VARCHAR(64) NOT NULL CHECK(event_type IN ('ShipmentCreated','ShipmentStatusChanged','ShipmentUpdated')), previous_status VARCHAR(64) CHECK(previous_status IN ('PREPARING','SHIPPED','IN_TRANSIT','DELIVERED','CANCELLED')), status VARCHAR(64) NOT NULL CHECK(status IN ('PREPARING','SHIPPED','IN_TRANSIT','DELIVERED','CANCELLED')), created_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, updated_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, previous_updated_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin, change_origin VARCHAR(64) CHECK(change_origin IN ('REST_CREATE','RABBITMQ_PAYMENT','REST_STATUS')), occurred_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL, quality_issues VARCHAR(1024) NOT NULL, received_record_id BIGINT NOT NULL UNIQUE, CHECK((event_type='ShipmentCreated' AND previous_status IS NULL AND previous_updated_at IS NULL AND status='PREPARING' AND (change_origin IS NULL OR change_origin IN ('REST_CREATE','RABBITMQ_PAYMENT'))) OR (event_type IN ('ShipmentStatusChanged','ShipmentUpdated') AND previous_updated_at IS NOT NULL AND (change_origin='REST_STATUS' OR (event_type='ShipmentUpdated' AND change_origin IS NULL)) AND ((previous_status='PREPARING' AND status IN ('SHIPPED','CANCELLED')) OR (previous_status='SHIPPED' AND status='IN_TRANSIT') OR (previous_status='IN_TRANSIT' AND status='DELIVERED')))) ,
 FOREIGN KEY (received_record_id) REFERENCES received_records(id),
 FOREIGN KEY (event_id) REFERENCES domain_events(event_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;

CREATE TABLE analytics_ingestion_guard (id INT PRIMARY KEY CHECK(id=1)) ENGINE=InnoDB;
INSERT INTO analytics_ingestion_guard(id) VALUES(1);
CREATE TABLE payment_observations (
 event_id CHAR(36) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
 order_id VARCHAR(128) NOT NULL,
 event_type VARCHAR(64) NOT NULL CHECK(event_type IN ('PaymentCompleted','PaymentRefunded')),
 status VARCHAR(32) NOT NULL CHECK(status IN ('SUCCESS','REFUNDED')),
 amount_exact LONGTEXT NOT NULL,
 occurred_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 quality_issues VARCHAR(1024) NOT NULL,
 received_record_id BIGINT NOT NULL UNIQUE,
 FOREIGN KEY(event_id) REFERENCES domain_events(event_id),
 FOREIGN KEY(received_record_id) REFERENCES received_records(id),
 CHECK((event_type='PaymentCompleted' AND status='SUCCESS') OR (event_type='PaymentRefunded' AND status='REFUNDED'))
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
CREATE INDEX payment_observations_order ON payment_observations(order_id,received_record_id);

CREATE INDEX price_history_product ON price_history(product_id);

CREATE VIEW event_type_counts AS SELECT event_type, count(*) AS event_count FROM business_events GROUP BY event_type;

CREATE VIEW receipt_status_counts AS SELECT status, count(*) AS record_count FROM received_records GROUP BY status;

CREATE INDEX domain_events_aggregate ON domain_events(source,aggregate_type,aggregate_id);

CREATE INDEX auth_observations_user ON auth_observations(user_id);

CREATE INDEX auth_observations_type_time ON auth_observations(event_type,occurred_at);

CREATE INDEX order_observations_order ON order_observations(order_id,received_record_id);

CREATE INDEX order_observations_type ON order_observations(event_type);

CREATE INDEX shipping_observations_shipment ON shipping_observations(shipment_id,received_record_id);

CREATE INDEX shipping_observations_order ON shipping_observations(order_id);

CREATE INDEX receipt_domains_source ON receipt_domains(source,received_record_id);
