package com.msoa.analytics.shipping;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import java.util.Set;

@Component
public record ShippingRuntimeSettings(
        @Value("${analytics.shipping.mode:disabled}") String mode,
        @Value("${analytics.domains.shipping.topic:shipping-events}") String topic,
        @Value("${analytics.domains.shipping.group-id:shipping-analytics-v1}") String group,
        @Value("${analytics.shipping.producer-ready:false}") boolean producerReady,
        @Value("${analytics.shipping.topic-confirmed:false}") boolean topicConfirmed,
        @Value("${analytics.shipping.reports-enabled:false}") boolean reportsEnabled,
        @Value("${server.address:127.0.0.1}") String serverAddress,
        @Value("${analytics.topic:catalog-events}") String catalogTopic,
        @Value("${spring.kafka.consumer.group-id:catalog-analytics-v1}") String catalogGroup,
        @Value("${analytics.security.reports-secured:false}") boolean reportsSecured) {
    @org.springframework.beans.factory.annotation.Autowired
    public ShippingRuntimeSettings {}
    public ShippingRuntimeSettings(String mode,String topic,String group,boolean producerReady,boolean topicConfirmed,boolean reportsEnabled,String serverAddress,String catalogTopic,String catalogGroup) {
        this(mode,topic,group,producerReady,topicConfirmed,reportsEnabled,serverAddress,catalogTopic,catalogGroup,false);
    }
    public static ShippingRuntimeSettings disabled() {
        return new ShippingRuntimeSettings("disabled","shipping-events","shipping-analytics-v1",false,false,false,"127.0.0.1","catalog-events","catalog-analytics-v1");
    }
    public void validate(boolean shippingRequested) {
        boolean local = Set.of("127.0.0.1","::1","localhost").contains(serverAddress);
        if (reportsEnabled && !local && !reportsSecured) throw new IllegalStateException("Shipping reports have no coordinated authorization yet: loopback binding required");
        if (!Set.of("disabled","test","production").contains(mode)) throw new IllegalStateException("Unsupported Shipping mode");
        if (!shippingRequested) {
            if (!mode.equals("disabled")) throw new IllegalStateException("Shipping mode requires explicit domain activation");
            return;
        }
        if (mode.equals("disabled")) throw new IllegalStateException("Shipping needs explicit test or production mode");
        if (topic.isBlank() || group.isBlank() || topic.equals(catalogTopic) || group.equals(catalogGroup))
            throw new IllegalStateException("Shipping topic and group must be distinct from Catalog");
        if (!topic.matches("[A-Za-z0-9._-]{1,249}") || Set.of(".","..").contains(topic))
            throw new IllegalStateException("Invalid Shipping topic name");
        if (mode.equals("test") && ((!local && !reportsSecured) || !topic.startsWith("analytics-shipping-it-") || !group.startsWith("analytics-shipping-it-")))
            throw new IllegalStateException("Shipping test mode requires loopback and isolated topic/group names");
        if (mode.equals("production") && (!producerReady || !topicConfirmed))
            throw new IllegalStateException("Production Shipping requires operator confirmation of the real producer and topic");
    }
}
