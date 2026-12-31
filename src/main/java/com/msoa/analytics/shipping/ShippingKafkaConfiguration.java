package com.msoa.analytics.shipping;
import com.msoa.analytics.service.EventProcessingService;
import org.springframework.context.annotation.*;
import tools.jackson.databind.json.JsonMapper;
@Configuration(proxyBeanMethods=false)
@Conditional(ShippingDomainEnabledCondition.class)
public class ShippingKafkaConfiguration {
    @Bean public ShipmentEventValidator shipmentEventValidator(JsonMapper mapper){return new ShipmentEventValidator(mapper);}
    @Bean public ShippingEventHandler shippingEventHandler(ShippingRuntimeSettings settings,ShipmentEventValidator validator,ShippingProjectionRepository repository){return new ShippingEventHandler(settings.topic(),validator,repository);}
    @Bean public ShippingEventConsumer shippingEventConsumer(EventProcessingService service){return new ShippingEventConsumer(service);}
}
