package com.msoa.analytics.consumer;

import com.msoa.analytics.service.EventProcessingService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class CatalogEventConsumer {
    private static final Logger log = LoggerFactory.getLogger(CatalogEventConsumer.class);
    private final EventProcessingService service;
    public CatalogEventConsumer(EventProcessingService service) { this.service = service; }

    @KafkaListener(id = "catalogAnalytics", topics = "${analytics.topic}",
            containerFactory = "kafkaListenerContainerFactory", idIsGroup = false)
    public void receive(ConsumerRecord<String, String> record) {
        try {
            String status = com.msoa.analytics.ingestion.RecordProcessor.process(service,record); // transaction interceptor commits before returning
            log.info("analytics_record_processed topic={} partition={} offset={} status={}",
                    record.topic(), record.partition(), record.offset(), status);
        } catch (RuntimeException e) {
            log.error("analytics_persistence_failed topic={} partition={} offset={}; consumer will stop without skipping record",
                    record.topic(), record.partition(), record.offset(), e);
            throw e;
        }
    }
}
