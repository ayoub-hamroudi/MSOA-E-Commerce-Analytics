package com.msoa.analytics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import tools.jackson.databind.json.JsonMapper;
import java.util.*;
import java.math.BigDecimal;
final class OrderFixtures {
    static final String ORDER=AuthFixtures.USER;
    static final String TOPIC="isolated-orders-unit-topic";
    static final JsonMapper JSON=new JsonMapper();
    static Map<String,Object> snapshot(String order,String status,boolean standalone) {
        return new LinkedHashMap<>(Map.of("id",order,"status",status,"total",new BigDecimal("120.50"),"standalone",standalone));
    }
    static String event(String type,String eventId) {
        return event(type,eventId,ORDER,type.equals("OrderCreated")?null:"PENDING_PAYMENT",type.equals("OrderCreated")?"PENDING_PAYMENT":type.equals("OrderCancelled")?"CANCELLED":"PAID",true,
            type.equals("OrderCreated")?"CREATE":type.equals("OrderCancelled")?"CANCEL_ROUTE":"STATUS_PATCH",type.equals("OrderCreated")?"2026-12-09T12:00:00Z":type.equals("OrderCancelled")?"2026-12-09T12:02:00Z":"2026-12-09T12:01:00Z");
    }
    static String event(String type,String eventId,String order,String previous,String status,boolean standalone,String origin,String time) {
        var data=new LinkedHashMap<String,Object>();data.put("before",previous==null?null:snapshot(order,previous,standalone));data.put("after",snapshot(order,status,standalone));data.put("changeOrigin",origin);
        return JSON.writeValueAsString(new LinkedHashMap<>(Map.of("schemaVersion",1,"eventId",eventId,"eventType",type,"occurredAt",time,"source","orders-service","aggregateType","Order","aggregateId",order,"data",data)));
    }
    @SuppressWarnings("unchecked") static String mutate(String raw,String path,Object value) {
        Map<String,Object> root=JSON.readValue(raw,Map.class);Map<String,Object> node=root;
        String[] fields=path.split("\\.");for(int i=0;i<fields.length-1;i++)node=(Map<String,Object>)node.get(fields[i]);
        node.put(fields[fields.length-1],value);return JSON.writeValueAsString(root);
    }
    static ConsumerRecord<String,String> record(long offset,String raw) { return new ConsumerRecord<>(TOPIC,0,offset,ORDER,raw); }
}
