package com.msoa.analytics.ingestion;

import com.msoa.analytics.service.EventProcessingService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.dao.TransientDataAccessException;

/** Each attempt calls the Spring transaction proxy. Exhaustion is rethrown to the stopping handler. */
public final class RecordProcessor {
    private RecordProcessor(){}
    public static String process(EventProcessingService service,ConsumerRecord<String,String> record){
        for(int attempt=0;;attempt++){
            try{return service.process(record);}
            catch(TransientDataAccessException ex){
                if(attempt>=2)throw ex;
                org.slf4j.LoggerFactory.getLogger(RecordProcessor.class).warn("analytics_retry topic={} partition={} offset={} attempt={}",record.topic(),record.partition(),record.offset(),attempt+1);
                try{Thread.sleep(50L*(attempt+1));}
                catch(InterruptedException interrupted){Thread.currentThread().interrupt();throw ex;}
            }
        }
    }
}
