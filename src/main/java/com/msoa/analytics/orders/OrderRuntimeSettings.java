package com.msoa.analytics.orders;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import java.util.Set;

@Component
public record OrderRuntimeSettings(
        @Value("${analytics.orders.mode:disabled}") String mode,
        @Value("${analytics.domains.orders.topic:order-events}") String topic,
        @Value("${analytics.domains.orders.group-id:orders-analytics-v1}") String group,
        @Value("${analytics.orders.producer-ready:false}") boolean producerReady,
        @Value("${analytics.orders.topic-confirmed:false}") boolean topicConfirmed,
        @Value("${analytics.orders.reports-enabled:false}") boolean reportsEnabled,
        @Value("${server.address:127.0.0.1}") String serverAddress,
        @Value("${analytics.topic:catalog-events}") String catalogTopic,
        @Value("${spring.kafka.consumer.group-id:catalog-analytics-v1}") String catalogGroup,
        @Value("${analytics.security.reports-secured:false}") boolean reportsSecured) {
    @org.springframework.beans.factory.annotation.Autowired
    public OrderRuntimeSettings {}
    public OrderRuntimeSettings(String mode,String topic,String group,boolean producerReady,boolean topicConfirmed,boolean reportsEnabled,String serverAddress,String catalogTopic,String catalogGroup) {
        this(mode,topic,group,producerReady,topicConfirmed,reportsEnabled,serverAddress,catalogTopic,catalogGroup,false);
    }
    public static OrderRuntimeSettings disabled() {
        return new OrderRuntimeSettings("disabled","order-events","orders-analytics-v1",false,false,false,"127.0.0.1","catalog-events","catalog-analytics-v1");
    }
    public void validate(boolean ordersRequested) {
        boolean local = Set.of("127.0.0.1","::1","localhost").contains(serverAddress);
        if (reportsEnabled && !local && !reportsSecured) throw new IllegalStateException("Orders reports have no coordinated authorization yet: loopback binding required");
        if (!Set.of("disabled","test","production").contains(mode)) throw new IllegalStateException("Unsupported Orders mode");
        if (!ordersRequested) {
            if (!mode.equals("disabled")) throw new IllegalStateException("Orders mode requires explicit domain activation");
            return;
        }
        if (mode.equals("disabled")) throw new IllegalStateException("Orders needs explicit test or production mode");
        if (topic.isBlank() || group.isBlank() || topic.equals(catalogTopic) || group.equals(catalogGroup))
            throw new IllegalStateException("Orders topic and group must be distinct from Catalog");
        if (!topic.matches("[A-Za-z0-9._-]{1,249}") || Set.of(".","..").contains(topic))
            throw new IllegalStateException("Invalid Orders topic name");
        if (mode.equals("test") && ((!local && !reportsSecured) || !topic.startsWith("analytics-orders-it-") || !group.startsWith("analytics-orders-it-")))
            throw new IllegalStateException("Orders test mode requires loopback and isolated topic/group names");
        if (mode.equals("production") && (!producerReady || !topicConfirmed))
            throw new IllegalStateException("Production Orders requires operator confirmation of the real producer and topic");
    }
}
