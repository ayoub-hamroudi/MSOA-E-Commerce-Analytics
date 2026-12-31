package com.msoa.analytics.orders;

import com.msoa.analytics.ingestion.ReceiptPayloadPolicy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import java.util.regex.Pattern;

@Component
public class OrderReceiptPayloadPolicy implements ReceiptPayloadPolicy {
    public static final String REDACTED="[REDACTED_ORDERS_REJECTED_PAYLOAD]";
    private final String topic;
    private static final Pattern AUTH_HINT=Pattern.compile("(?<!\\\\)\"(?:source\"\\s*:\\s*\"orders-service|eventType\"\\s*:\\s*\"(?:OrderCreated|OrderCancelled|OrderStatusChanged))\"");
    public OrderReceiptPayloadPolicy(@Value("${analytics.domains.orders.topic:order-events}") String topic) { this.topic=topic; }
    public String store(String topic,String raw,String status) {
        if (status.equals("REJECTED") && (this.topic.equals(topic) || (raw!=null && AUTH_HINT.matcher(raw).find()))) return REDACTED;
        return raw;
    }
}
