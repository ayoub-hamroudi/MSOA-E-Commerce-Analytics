package com.msoa.analytics.shipping;

import com.msoa.analytics.service.EventProcessingService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;

public class ShippingEventConsumer {
    private static final Logger log=LoggerFactory.getLogger(ShippingEventConsumer.class);
    private final EventProcessingService service;
    public ShippingEventConsumer(EventProcessingService service) { this.service=service; }
    @KafkaListener(id="shippingAnalytics",topics="${analytics.domains.shipping.topic}",groupId="${analytics.domains.shipping.group-id}",containerFactory="kafkaListenerContainerFactory")
    public void receive(ConsumerRecord<String,String> record) {
        String status=com.msoa.analytics.ingestion.RecordProcessor.process(service,record); // DB commit completes before the container can commit this offset.
        log.info("shipping_record_processed topic={} partition={} offset={} status={}",record.topic(),record.partition(),record.offset(),status);
    }
}
