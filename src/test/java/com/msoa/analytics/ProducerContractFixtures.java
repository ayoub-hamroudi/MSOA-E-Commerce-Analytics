package com.msoa.analytics;
import java.util.*;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import tools.jackson.databind.json.JsonMapper;

final class ProducerContractFixtures {
    static final String PAYMENTS_TOPIC="analytics-payments-it-unit";
    static String authCreated(String id){
        return AuthFixtures.event("UserRegistered",id).replace("UserRegistered","UserCreated").replace("\"role\":\"CUSTOMER\"","\"role\":\"CUSTOMER\",\"createdAt\":\"2026-12-09T11:59:00.123456789Z\"");
    }
    static String shipping(String type,String id){
        var json=new JsonMapper();var n=(tools.jackson.databind.node.ObjectNode)json.readTree(ShippingFixtures.event(type.equals("ShipmentUpdated")?"ShipmentStatusChanged":type,id));
        n.put("eventType",type);((tools.jackson.databind.node.ObjectNode)n.get("data")).remove("changeOrigin");return json.writeValueAsString(n);
    }
    static String payment(String type,String id,String amount,String time){
        String status=type.equals("PaymentCompleted")?"SUCCESS":"REFUNDED";
        return "{\"schemaVersion\":1,\"eventId\":\""+id+"\",\"eventType\":\""+type+"\",\"occurredAt\":\""+time+"\",\"source\":\"payments-service\",\"aggregateType\":\"Payment\",\"aggregateId\":\""+OrderFixtures.ORDER+"\",\"data\":{\"after\":{\"orderId\":\""+OrderFixtures.ORDER+"\",\"amount\":"+amount+",\"status\":\""+status+"\"}}}";
    }
    static ConsumerRecord<String,String> paymentRecord(long offset,String raw){return new ConsumerRecord<>(PAYMENTS_TOPIC,0,offset,OrderFixtures.ORDER,raw);}
}
