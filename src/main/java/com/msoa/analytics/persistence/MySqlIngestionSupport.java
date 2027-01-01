package com.msoa.analytics.persistence;

import com.msoa.analytics.ingestion.ValidatedDomainEvent;
import java.sql.Statement;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.support.GeneratedKeyHolder;

/** Initial bounded single-writer policy across listeners/replicas, enforced by an InnoDB row lock. */
@Component @Profile("mysql")
public class MySqlIngestionSupport {
    private final JdbcTemplate jdbc;
    public MySqlIngestionSupport(JdbcTemplate jdbc){this.jdbc=jdbc;}
    public void lock(){jdbc.queryForObject("SELECT id FROM analytics_ingestion_guard WHERE id=1 FOR UPDATE",Integer.class);}
    public long receipt(ConsumerRecord<String,String> r,String payload,String status,String reason,String id){
        var keys=new GeneratedKeyHolder();
        jdbc.update(c->{
            var p=c.prepareStatement("INSERT INTO received_records(topic,partition_number,record_offset,message_key,raw_payload,received_at,status,reason,event_id) VALUES(?,?,?,?,?,?,?,?,?)",Statement.RETURN_GENERATED_KEYS);
            Object[] values={r.topic(),r.partition(),r.offset(),r.key(),payload,java.time.Instant.now().toString(),status,reason,id};
            for(int i=0;i<values.length;i++)p.setObject(i+1,values[i]);return p;
        },keys);
        if(keys.getKey()==null)throw new IllegalStateException("MySQL did not return a generated receipt id");
        return keys.getKey().longValue();
    }
    public void eventTime(ValidatedDomainEvent event){
        var t=event.envelope().occurredAt();
        jdbc.update("UPDATE domain_events SET occurred_epoch_second=?,occurred_nano=? WHERE event_id=?",t.getEpochSecond(),t.getNano(),event.envelope().eventId().toString());
    }
}
