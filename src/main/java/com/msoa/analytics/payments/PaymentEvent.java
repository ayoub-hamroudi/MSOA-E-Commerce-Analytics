package com.msoa.analytics.payments;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.UUID;
/** Wire contract from PaymentRepository.insertBusinessEvent. No invented before/currency/payment id. */
public record PaymentEvent(int schemaVersion,UUID eventId,String eventType,Instant occurredAt,
        String source,String aggregateType,String aggregateId,Data data) {
    public record Data(After after){}
    public record After(String orderId,BigDecimal amount,String status){}
}
