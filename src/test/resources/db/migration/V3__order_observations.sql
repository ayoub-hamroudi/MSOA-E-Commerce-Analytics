CREATE TABLE order_observations (
 event_id TEXT PRIMARY KEY NOT NULL REFERENCES domain_events(event_id),
 order_id TEXT NOT NULL,
 event_type TEXT NOT NULL CHECK(event_type IN ('OrderCreated','OrderCancelled','OrderStatusChanged')),
 previous_status TEXT CHECK(previous_status IN ('PENDING_PAYMENT','PAID','SHIPPED','DELIVERED','CANCELLED')),
 status TEXT NOT NULL CHECK(status IN ('PENDING_PAYMENT','PAID','SHIPPED','DELIVERED','CANCELLED')),
 total TEXT NOT NULL,
 standalone INTEGER NOT NULL CHECK(standalone IN (0,1)),
 change_origin TEXT NOT NULL CHECK(change_origin IN ('CREATE','STATUS_PATCH','CANCEL_ROUTE')),
 occurred_at TEXT NOT NULL,
 quality_issues TEXT NOT NULL,
 received_record_id INTEGER NOT NULL UNIQUE REFERENCES received_records(id),
 CHECK((event_type='OrderCreated' AND previous_status IS NULL AND status='PENDING_PAYMENT' AND change_origin='CREATE')
 OR (event_type='OrderCancelled' AND previous_status IN ('PENDING_PAYMENT','PAID') AND status='CANCELLED' AND change_origin IN ('STATUS_PATCH','CANCEL_ROUTE'))
 OR (event_type='OrderStatusChanged' AND change_origin='STATUS_PATCH' AND ((previous_status='PENDING_PAYMENT' AND status='PAID') OR (previous_status='PAID' AND status='SHIPPED') OR (previous_status='SHIPPED' AND status='DELIVERED'))))
);
CREATE INDEX order_observations_order ON order_observations(order_id,received_record_id);
CREATE INDEX order_observations_type ON order_observations(event_type);
