package com.msoa.analytics.orders;
import com.msoa.analytics.service.EventProcessingService;
import org.springframework.context.annotation.*;
import tools.jackson.databind.json.JsonMapper;
@Configuration(proxyBeanMethods=false)
@Conditional(OrderDomainEnabledCondition.class)
public class OrdersKafkaConfiguration {
    @Bean public OrderEventValidator orderEventValidator(JsonMapper mapper){return new OrderEventValidator(mapper);}
    @Bean public OrderEventHandler orderEventHandler(OrderRuntimeSettings settings,OrderEventValidator validator,OrderProjectionRepository repository){return new OrderEventHandler(settings.topic(),validator,repository);}
    @Bean public OrderEventConsumer orderEventConsumer(EventProcessingService service){return new OrderEventConsumer(service);}
}
