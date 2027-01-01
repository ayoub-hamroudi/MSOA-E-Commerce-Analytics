package com.msoa.analytics.orders;

import com.msoa.analytics.service.EventProcessingService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;

public class OrderEventConsumer {
    private static final Logger log=LoggerFactory.getLogger(OrderEventConsumer.class);
    private final EventProcessingService service;
    public OrderEventConsumer(EventProcessingService service) { this.service=service; }
    @KafkaListener(id="ordersAnalytics",topics="${analytics.domains.orders.topic}",groupId="${analytics.domains.orders.group-id}",containerFactory="kafkaListenerContainerFactory")
    public void receive(ConsumerRecord<String,String> record) {
        String status=com.msoa.analytics.ingestion.RecordProcessor.process(service,record); // DB commit completes before the container can commit this offset.
        log.info("orders_record_processed topic={} partition={} offset={} status={}",record.topic(),record.partition(),record.offset(),status);
    }
}
