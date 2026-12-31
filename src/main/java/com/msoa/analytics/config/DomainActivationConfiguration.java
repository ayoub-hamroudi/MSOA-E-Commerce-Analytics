package com.msoa.analytics.config;

import com.msoa.analytics.auth.AuthRuntimeSettings;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import java.util.Arrays;
import java.util.Set;
import java.util.stream.Collectors;

@Configuration(proxyBeanMethods = false)
public class DomainActivationConfiguration {
    private final AuthRuntimeSettings auth;
    private final com.msoa.analytics.orders.OrderRuntimeSettings orders;
    private final com.msoa.analytics.shipping.ShippingRuntimeSettings shipping;
    public DomainActivationConfiguration() { this(AuthRuntimeSettings.disabled()); }
    public DomainActivationConfiguration(AuthRuntimeSettings auth) { this(auth,com.msoa.analytics.orders.OrderRuntimeSettings.disabled()); }
    public DomainActivationConfiguration(AuthRuntimeSettings auth,com.msoa.analytics.orders.OrderRuntimeSettings orders) { this(auth,orders,com.msoa.analytics.shipping.ShippingRuntimeSettings.disabled()); }
    public DomainActivationConfiguration(AuthRuntimeSettings auth,com.msoa.analytics.orders.OrderRuntimeSettings orders,com.msoa.analytics.shipping.ShippingRuntimeSettings shipping) { this.auth=auth;this.orders=orders;this.shipping=shipping; }
    @Autowired
    public DomainActivationConfiguration(AuthRuntimeSettings auth,com.msoa.analytics.orders.OrderRuntimeSettings orders,org.springframework.beans.factory.ObjectProvider<com.msoa.analytics.shipping.ShippingRuntimeSettings> settings) {
        this(auth,orders,settings.getIfAvailable(com.msoa.analytics.shipping.ShippingRuntimeSettings::disabled));
    }
    @Bean
    public Set<String> enabledAnalyticsDomains(@Value("${analytics.domains.enabled:catalog}") String domains) {
        Set<String> enabled=Arrays.stream(domains.split(",")).map(String::strip).collect(Collectors.toSet());
        if (!enabled.contains("catalog") || !Set.of("catalog","auth","orders","shipping").containsAll(enabled))
            throw new IllegalStateException("Only Catalog and explicitly configured Auth/Orders/Shipping are supported");
        auth.validate(enabled.contains("auth"));
        orders.validate(enabled.contains("orders"));
        if(enabled.contains("orders") && enabled.contains("auth") && (orders.topic().equals(auth.topic()) || orders.group().equals(auth.group())))
            throw new IllegalStateException("Orders and Auth require distinct topics and groups");
        shipping.validate(enabled.contains("shipping"));
        if(enabled.contains("shipping")){
            if(enabled.contains("auth") && (shipping.topic().equals(auth.topic()) || shipping.group().equals(auth.group())))throw new IllegalStateException("Shipping and Auth require distinct resources");
            if(enabled.contains("orders") && (shipping.topic().equals(orders.topic()) || shipping.group().equals(orders.group())))throw new IllegalStateException("Shipping and Orders require distinct resources");
        }
        return Set.copyOf(enabled);
    }
}
