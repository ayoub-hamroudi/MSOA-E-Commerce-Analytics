package com.msoa.analytics.auth;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import java.util.Set;

@Component
public record AuthRuntimeSettings(
        @Value("${analytics.auth.mode:disabled}") String mode,
        @Value("${analytics.domains.auth.topic:auth-events}") String topic,
        @Value("${analytics.domains.auth.group-id:auth-analytics-v1}") String group,
        @Value("${analytics.auth.producer-ready:false}") boolean producerReady,
        @Value("${analytics.auth.topic-confirmed:false}") boolean topicConfirmed,
        @Value("${analytics.auth.reports-enabled:false}") boolean reportsEnabled,
        @Value("${server.address:127.0.0.1}") String serverAddress,
        @Value("${analytics.topic:catalog-events}") String catalogTopic,
        @Value("${spring.kafka.consumer.group-id:catalog-analytics-v1}") String catalogGroup,
        @Value("${analytics.security.reports-secured:false}") boolean reportsSecured) {
    @org.springframework.beans.factory.annotation.Autowired
    public AuthRuntimeSettings {}
    public AuthRuntimeSettings(String mode,String topic,String group,boolean producerReady,boolean topicConfirmed,boolean reportsEnabled,String serverAddress,String catalogTopic,String catalogGroup) {
        this(mode,topic,group,producerReady,topicConfirmed,reportsEnabled,serverAddress,catalogTopic,catalogGroup,false);
    }
    public static AuthRuntimeSettings disabled() {
        return new AuthRuntimeSettings("disabled","auth-events","auth-analytics-v1",false,false,false,"127.0.0.1","catalog-events","catalog-analytics-v1");
    }
    public void validate(boolean authRequested) {
        boolean local = Set.of("127.0.0.1","::1","localhost").contains(serverAddress);
        if (reportsEnabled && !local && !reportsSecured) throw new IllegalStateException("Auth reports have no coordinated authorization yet: loopback binding required");
        if (!Set.of("disabled","test","production").contains(mode)) throw new IllegalStateException("Unsupported Auth mode");
        if (!authRequested) {
            if (!mode.equals("disabled")) throw new IllegalStateException("Auth mode requires explicit domain activation");
            return;
        }
        if (mode.equals("disabled")) throw new IllegalStateException("Auth needs explicit test or production mode");
        if (topic.isBlank() || group.isBlank() || topic.equals(catalogTopic) || group.equals(catalogGroup))
            throw new IllegalStateException("Auth topic and group must be distinct from Catalog");
        if (!topic.matches("[A-Za-z0-9._-]{1,249}") || Set.of(".","..").contains(topic))
            throw new IllegalStateException("Invalid Auth topic name");
        if (mode.equals("test") && ((!local && !reportsSecured) || !topic.startsWith("analytics-auth-it-") || !group.startsWith("analytics-auth-it-")))
            throw new IllegalStateException("Auth test mode requires loopback and isolated topic/group names");
        if (mode.equals("production") && (!producerReady || !topicConfirmed))
            throw new IllegalStateException("Production Auth requires operator confirmation of the real producer and topic");
    }
}
