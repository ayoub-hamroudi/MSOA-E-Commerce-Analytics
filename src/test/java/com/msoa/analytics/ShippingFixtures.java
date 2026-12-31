package com.msoa.analytics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import tools.jackson.databind.json.JsonMapper;
import java.util.*;
final class ShippingFixtures {
    static final String SHIPMENT=OrderFixtures.ORDER,ORDER="legacy-order-42",TOPIC="isolated-shipping-unit-topic";
    static final String CREATED="2026-12-09T12:00:00Z";
    static final JsonMapper JSON=new JsonMapper();
    static Map<String,Object> snapshot(String shipment,String order,String status,String updated){
        return new LinkedHashMap<>(Map.of("id",shipment,"orderId",order,"status",status,"createdAt",CREATED,"updatedAt",updated));
    }
    static String event(String type,String id){return event(type,id,SHIPMENT,ORDER,type.equals("ShipmentCreated")?null:"PREPARING",type.equals("ShipmentCreated")?"PREPARING":"SHIPPED",type.equals("ShipmentCreated")?"REST_CREATE":"REST_STATUS",type.equals("ShipmentCreated")?CREATED:"2026-12-09T12:01:00Z",CREATED,type.equals("ShipmentCreated")?CREATED:"2026-12-09T12:01:00Z");}
    static String event(String type,String id,String shipment,String order,String before,String after,String origin,String occurred,String beforeUpdated,String afterUpdated){
        var data=new LinkedHashMap<String,Object>();data.put("before",before==null?null:snapshot(shipment,order,before,beforeUpdated));data.put("after",snapshot(shipment,order,after,afterUpdated));data.put("changeOrigin",origin);
        return JSON.writeValueAsString(Map.of("schemaVersion",1,"eventId",id,"eventType",type,"occurredAt",occurred,"source","shipping-service","aggregateType","Shipment","aggregateId",shipment,"data",data));
    }
    static ConsumerRecord<String,String> record(long offset,String raw){return new ConsumerRecord<>(TOPIC,0,offset,SHIPMENT,raw);}
    static String mutate(String raw,String path,Object value){return OrderFixtures.mutate(raw,path,value);}
}
