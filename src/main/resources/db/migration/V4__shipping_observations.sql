CREATE TABLE shipping_observations (
 event_id TEXT PRIMARY KEY NOT NULL REFERENCES domain_events(event_id),
 shipment_id TEXT NOT NULL,
 order_id TEXT NOT NULL,
 event_type TEXT NOT NULL CHECK(event_type IN ('ShipmentCreated','ShipmentStatusChanged')),
 previous_status TEXT CHECK(previous_status IN ('PREPARING','SHIPPED','IN_TRANSIT','DELIVERED','CANCELLED')),
 status TEXT NOT NULL CHECK(status IN ('PREPARING','SHIPPED','IN_TRANSIT','DELIVERED','CANCELLED')),
 created_at TEXT NOT NULL,
 updated_at TEXT NOT NULL,
 previous_updated_at TEXT,
 change_origin TEXT NOT NULL CHECK(change_origin IN ('REST_CREATE','RABBITMQ_PAYMENT','REST_STATUS')),
 occurred_at TEXT NOT NULL,
 quality_issues TEXT NOT NULL,
 received_record_id INTEGER NOT NULL UNIQUE REFERENCES received_records(id),
 CHECK((event_type='ShipmentCreated' AND previous_status IS NULL AND previous_updated_at IS NULL AND status='PREPARING' AND change_origin IN ('REST_CREATE','RABBITMQ_PAYMENT'))
 OR (event_type='ShipmentStatusChanged' AND previous_updated_at IS NOT NULL AND change_origin='REST_STATUS' AND ((previous_status='PREPARING' AND status IN ('SHIPPED','CANCELLED')) OR (previous_status='SHIPPED' AND status='IN_TRANSIT') OR (previous_status='IN_TRANSIT' AND status='DELIVERED'))))
);
CREATE INDEX shipping_observations_shipment ON shipping_observations(shipment_id,received_record_id);
CREATE INDEX shipping_observations_order ON shipping_observations(order_id);
