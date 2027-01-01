package com.msoa.analytics.payments;
import com.msoa.analytics.ingestion.ReceiptPayloadPolicy;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.beans.factory.annotation.Value;
@Component @Profile("mysql")
public class PaymentPayloadPolicy implements ReceiptPayloadPolicy {
    private final String topic;
    public PaymentPayloadPolicy(@Value("${analytics.domains.payments.topic:payments-events}")String topic){this.topic=topic;}
    public String store(String receivedTopic,String raw,String status){
        return "REJECTED".equals(status) && (topic.equals(receivedTopic) || raw!=null && raw.contains("payments-service")) ? "[REDACTED_PAYMENT_REJECTED_PAYLOAD]" : raw;
    }
}
