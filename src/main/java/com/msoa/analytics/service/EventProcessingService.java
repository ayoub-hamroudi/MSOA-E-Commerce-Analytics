package com.msoa.analytics.service;

import com.msoa.analytics.contract.EnvelopeReader;
import com.msoa.analytics.event.CatalogEventParser;
import com.msoa.analytics.event.EventValidationException;
import com.msoa.analytics.ingestion.EventDomainHandler;
import com.msoa.analytics.ingestion.EventDomainRegistry;
import com.msoa.analytics.ingestion.ValidatedDomainEvent;
import com.msoa.analytics.persistence.EventFingerprints;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
import java.time.Instant;

@Service
public class EventProcessingService {
    private final JdbcTemplate jdbc;
    private final EnvelopeReader reader;
    private final EventDomainRegistry domains;
    private final CatalogEventParser catalogParser;
    private final java.util.List<com.msoa.analytics.ingestion.ReceiptPayloadPolicy> payloadPolicies;
    private final com.msoa.analytics.persistence.MySqlIngestionSupport mysql;
    public EventProcessingService(JdbcTemplate jdbc, EnvelopeReader reader, EventDomainRegistry domains, CatalogEventParser catalogParser,
            org.springframework.beans.factory.ObjectProvider<com.msoa.analytics.ingestion.ReceiptPayloadPolicy> policies,
            org.springframework.beans.factory.ObjectProvider<com.msoa.analytics.persistence.MySqlIngestionSupport> mysql) {
        this.jdbc = jdbc; this.reader = reader; this.domains = domains; this.catalogParser = catalogParser;
        this.payloadPolicies=policies.orderedStream().toList();
        this.mysql=mysql.getObject();
    }
    @Transactional
    public String process(ConsumerRecord<String, String> record) {
        if (record == null || record.topic() == null || record.topic().isBlank() || record.partition() < 0 || record.offset() < 0)
            throw new IllegalArgumentException("Invalid Kafka coordinates: durable receipt impossible");
        mysql.lock(); // First statement: serializes read-before-insert and projections across transactions.
        var previous = jdbc.queryForList("SELECT status FROM received_records WHERE topic=? AND partition_number=? AND record_offset=?",
                String.class, record.topic(), record.partition(), record.offset());
        if (!previous.isEmpty()) return previous.get(0);
        if(record.value()!=null && record.value().length()>262144){receipt(record,"REJECTED","PAYLOAD_TOO_LARGE",null);return "REJECTED";}
        ValidatedDomainEvent event;
        EventDomainHandler handler;
        try {
            var node = reader.read(record.value());
            if ("catalog-service".equals(domains.sourceForTopic(record.topic())) && catalogParser.isLegacyDemo(node)) {
                receipt(record, "LEGACY_DEMO", "LEGACY_DEMO_CONTRACT", node.get("eventId").asString());
                return "LEGACY_DEMO";
            }
            var envelope = reader.envelope(node, record.key());
            handler = domains.resolve(record.topic(), envelope);
            event = handler.validate(envelope, node, record.key());
        } catch (EventValidationException e) {
            receipt(record, "REJECTED", e.reason(), null); return "REJECTED";
        }
        String id = event.envelope().eventId().toString();
        String fingerprint = EventFingerprints.sha256(event.canonicalPayload());
        var existing = jdbc.queryForList("SELECT fingerprint FROM domain_events WHERE event_id=?", String.class, id);
        if (!existing.isEmpty()) {
            boolean identical = fingerprint.equals(existing.get(0));
            String status = identical ? "DUPLICATE" : "REJECTED";
            receipt(record, status, identical ? "EVENT_ID_ALREADY_PROCESSED" : "EVENT_ID_CONFLICT", id); return status;
        }
        long receiptId = receipt(record, "ACCEPTED", "", id);
        var e = event.envelope();
        jdbc.update("INSERT INTO domain_events(event_id,schema_version,source,event_type,aggregate_type,aggregate_id,occurred_at,payload_json,fingerprint,fingerprint_version,received_record_id) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                id, e.schemaVersion(), e.source(), e.eventType(), e.aggregateType(), e.aggregateId(), e.occurredAt().toString(),
                event.canonicalPayload(), fingerprint, event.fingerprintVersion(), receiptId);
        mysql.eventTime(event);
        handler.project(event, receiptId);
        return "ACCEPTED";
    }
    private long receipt(ConsumerRecord<String, String> record, String status, String reason, String id) {
        String storedPayload=record.value();
        if("PAYLOAD_TOO_LARGE".equals(reason))storedPayload="[REDACTED_OVERSIZE_PAYLOAD]";
        for (var policy:payloadPolicies) storedPayload=policy.store(record.topic(),storedPayload,status);
        long receiptId = mysql.receipt(record,storedPayload,status,reason,id);
        jdbc.update("INSERT INTO receipt_domains(received_record_id,source) VALUES(?,?)", receiptId, domains.sourceForTopic(record.topic()));
        return receiptId;
    }
}
