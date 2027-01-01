package com.msoa.analytics.auth;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Transactional;
import java.util.LinkedHashMap;
import java.util.Map;

@Repository
public class AuthProjectionRepository {
    private final JdbcTemplate jdbc;
    public AuthProjectionRepository(JdbcTemplate jdbc) { this.jdbc = jdbc; }
    public void project(AuthEvent event) {
        boolean failed = event.eventType().equals("LoginFailed");
        String outcome = java.util.Set.of("UserRegistered","UserCreated").contains(event.eventType()) ? "REGISTERED" : failed ? "FAILED" : "SUCCEEDED";
        jdbc.update("INSERT INTO auth_observations(event_id,event_type,user_id,attempt_id,occurred_at,outcome) VALUES(?,?,?,?,?,?)",
                event.eventId().toString(),event.eventType(),failed ? null : event.aggregateId(),failed ? event.aggregateId() : null,event.occurredAt().toString(),outcome);
    }
    @Transactional(readOnly = true)
    public Map<String,Object> statistics() {
        Map<String,Object> result = new LinkedHashMap<>();
        result.put("registeredUsersObserved",jdbc.queryForObject("SELECT count(DISTINCT user_id) FROM auth_observations WHERE event_type IN ('UserRegistered','UserCreated')",Long.class));
        result.put("successfulLogins",jdbc.queryForObject("SELECT count(*) FROM auth_observations WHERE event_type='LoginSucceeded'",Long.class));
        result.put("failedLogins",jdbc.queryForObject("SELECT count(*) FROM auth_observations WHERE event_type='LoginFailed'",Long.class));
        result.put("scope","Distinct registered user IDs and unique login events observed only; not the Auth database population or active sessions");
        return result;
    }
}
