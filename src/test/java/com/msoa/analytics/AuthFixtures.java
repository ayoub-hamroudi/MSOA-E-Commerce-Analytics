package com.msoa.analytics;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import tools.jackson.databind.json.JsonMapper;
import java.util.Map;
import java.util.LinkedHashMap;

final class AuthFixtures {
    static final String USER="11111111-1111-4111-8111-111111111111";
    static final String ATTEMPT="22222222-2222-4222-8222-222222222222";
    static final String AUTH_TOPIC="analytics-auth-it-unit";
    static String event(String type,String id) { return event(type,id,type.equals("LoginFailed")?ATTEMPT:USER); }
    static String event(String type,String id,String aggregate) {
        Map<String,Object> after=switch(type) {
            case "UserRegistered" -> Map.of("id",aggregate,"role","CUSTOMER");
            case "LoginSucceeded" -> Map.of("outcome","SUCCEEDED");
            case "LoginFailed" -> Map.of("outcome","FAILED","reasonCode","INVALID_CREDENTIALS");
            default -> throw new IllegalArgumentException("Unknown test type");
        };
        Map<String,Object> data=new LinkedHashMap<>();data.put("before",null);data.put("after",after);
        return new JsonMapper().writeValueAsString(Map.of("schemaVersion",1,"eventId",id,"eventType",type,
                "occurredAt","2026-12-09T12:00:00Z","source","auth-service",
                "aggregateType",type.equals("LoginFailed")?"AuthenticationAttempt":"User","aggregateId",aggregate,"data",data));
    }
    static ConsumerRecord<String,String> record(long offset,String type,String id) {
        return new ConsumerRecord<>(AUTH_TOPIC,0,offset,type.equals("LoginFailed")?ATTEMPT:USER,event(type,id));
    }
}
