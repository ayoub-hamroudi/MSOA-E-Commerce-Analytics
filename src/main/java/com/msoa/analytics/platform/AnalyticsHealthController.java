package com.msoa.analytics.platform;
import java.util.*;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.*;
import org.springframework.core.env.Environment;
import org.springframework.http.ResponseEntity;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
@RestController @Profile("mysql")
public class AnalyticsHealthController {
    private final JdbcTemplate jdbc;private final Environment env;private final KafkaListenerEndpointRegistry registry;
    public AnalyticsHealthController(JdbcTemplate jdbc,Environment env,KafkaListenerEndpointRegistry registry){this.jdbc=jdbc;this.env=env;this.registry=registry;}
    @GetMapping("/analytics/health")public ResponseEntity<Map<String,Object>> readiness(){
        boolean db;
        try{db=Integer.valueOf(1).equals(jdbc.queryForObject("SELECT 1",Integer.class));}catch(org.springframework.dao.DataAccessException e){db=false;}
        boolean consumption=env.getProperty("spring.kafka.listener.auto-startup",Boolean.class,true);var listeners=new TreeMap<String,Boolean>();
        for(String domain:env.getProperty("analytics.domains.enabled","catalog").split(",")){
            String id=domain.strip().equals("catalog")?"catalogAnalytics":domain.strip()+"Analytics";var c=registry.getListenerContainer(id);listeners.put(domain.strip(),c!=null && c.isRunning());
        }
        boolean ready=db && (!consumption || listeners.values().stream().allMatch(Boolean::booleanValue));
        return ResponseEntity.status(ready?200:503).body(Map.of("ready",ready,"databaseAvailable",db,"consumptionEnabled",consumption,"listeners",listeners,"scope","Readiness only; no Kafka reachability, lag or historical completeness guarantee"));
    }
}
