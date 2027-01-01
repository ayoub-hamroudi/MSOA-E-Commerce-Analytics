package com.msoa.analytics.payments;
import com.msoa.analytics.ingestion.*;
import com.msoa.analytics.contract.EventEnvelope;
import com.msoa.analytics.service.EventProcessingService;
import java.util.*;
import org.springframework.context.annotation.*;
import org.springframework.core.type.AnnotatedTypeMetadata;
import org.springframework.kafka.annotation.KafkaListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@Configuration(proxyBeanMethods=false) @Profile("mysql") @Conditional(PaymentConfiguration.Enabled.class)
public class PaymentConfiguration {
    public static class Enabled implements Condition {
        public boolean matches(ConditionContext c,AnnotatedTypeMetadata m){return Arrays.stream(c.getEnvironment().getProperty("analytics.domains.enabled","catalog").split(",")).map(String::strip).anyMatch("payments"::equals);}
    }
    @Bean public PaymentEventValidator paymentEventValidator(JsonMapper mapper){return new PaymentEventValidator(mapper);}
    @Bean public EventDomainHandler paymentHandler(PaymentRuntimeSettings s,PaymentEventValidator v,PaymentProjectionRepository repository){
        return new EventDomainHandler(){
            public String source(){return "payments-service";} public String topic(){return s.topic();} public String aggregateType(){return "Payment";}
            public Set<String> eventTypes(){return Set.of("PaymentCompleted","PaymentRefunded");}
            public ValidatedDomainEvent validate(EventEnvelope e,JsonNode n,String key){return v.validate(e,n);}
            public void project(ValidatedDomainEvent event,long receipt){repository.project(((PaymentEventValidator.ValidatedPayment)event).event(),receipt);}
        };
    }
    @Bean public PaymentConsumer paymentConsumer(EventProcessingService service){return new PaymentConsumer(service);}
    public static class PaymentConsumer {
        private final EventProcessingService service;
        public PaymentConsumer(EventProcessingService service){this.service=service;}
        @KafkaListener(id="paymentsAnalytics",topics="${analytics.domains.payments.topic:payments-events}",groupId="${analytics.domains.payments.group-id:payments-analytics-v1}",containerFactory="kafkaListenerContainerFactory")
        public void receive(ConsumerRecord<String,String> record){
            String status=RecordProcessor.process(service,record);
            org.slf4j.LoggerFactory.getLogger(PaymentConsumer.class).info("payment_record_processed topic={} partition={} offset={} status={}",record.topic(),record.partition(),record.offset(),status);
        }
    }
}
