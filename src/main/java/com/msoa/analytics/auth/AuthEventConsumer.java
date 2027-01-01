package com.msoa.analytics.auth;

import com.msoa.analytics.service.EventProcessingService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;

public class AuthEventConsumer {
    private static final Logger log=LoggerFactory.getLogger(AuthEventConsumer.class);
    private final EventProcessingService service;
    public AuthEventConsumer(EventProcessingService service) { this.service=service; }
    @KafkaListener(id="authAnalytics",topics="${analytics.domains.auth.topic}",groupId="${analytics.domains.auth.group-id}",containerFactory="kafkaListenerContainerFactory")
    public void receive(ConsumerRecord<String,String> record) {
        String status=com.msoa.analytics.ingestion.RecordProcessor.process(service,record); // DB commit completes before the container can commit this offset.
        log.info("auth_record_processed topic={} partition={} offset={} status={}",record.topic(),record.partition(),record.offset(),status);
    }
}
