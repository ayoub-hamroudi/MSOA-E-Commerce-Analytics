package com.msoa.analytics.replay;
import java.util.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import com.msoa.analytics.persistence.EventFingerprints;
import com.msoa.analytics.service.EventProcessingService;
import com.msoa.analytics.ingestion.RecordProcessor;

/** Rebuilds into a distinct MySQL database, never deletes a ledger or publishes to Kafka. */
public final class JournalRebuilder {
    private final JdbcTemplate source,target;private final EventProcessingService processor;
    public JournalRebuilder(JdbcTemplate source,JdbcTemplate target,EventProcessingService processor){this.source=source;this.target=target;this.processor=processor;}
    public record Result(long throughReceipt,long journalEvents,long targetEvents,String identityDigest){}
    public Result rebuild(long through,boolean resume){
        if(through<0)throw new IllegalArgumentException("Nonnegative fixed receipt boundary required");
        Long maximum=source.queryForObject("SELECT COALESCE(max(id),0) FROM received_records",Long.class);
        if(through>maximum)throw new IllegalArgumentException("Replay boundary exceeds available source receipts");
        String identitySql="SELECT CONCAT(@@server_uuid,':',DATABASE())";
        if(Objects.equals(source.queryForObject(identitySql,String.class),target.queryForObject(identitySql,String.class)))throw new IllegalStateException("Source and target must be physically distinct MySQL databases");
        long targetReceipts=target.queryForObject("SELECT count(*) FROM received_records",Long.class);
        if(!resume && targetReceipts!=0)throw new IllegalStateException("Fresh replay target required unless resume is explicit");
        var rows=source.queryForList("SELECT e.event_id,e.payload_json,e.fingerprint,e.fingerprint_version,r.topic,r.partition_number,r.record_offset,r.message_key FROM domain_events e JOIN received_records r ON r.id=e.received_record_id WHERE r.id<=? ORDER BY r.id",through);
        // A bounded administrative tool, not a live HTTP operation. Bound source data in its isolated copy.
        var manifest=new StringBuilder();long events=0;
        var expected=new HashSet<String>();for(var row:rows)expected.add((String)row.get("event_id"));
        for(String id:target.queryForList("SELECT event_id FROM domain_events",String.class))if(!expected.contains(id))throw new IllegalStateException("Target contains events outside replay manifest");
        for(var row:rows){
            String payload=(String)row.get("payload_json"),hash=(String)row.get("fingerprint");
            if(!hash.equals(EventFingerprints.sha256(payload)))throw new IllegalStateException("Source journal fingerprint mismatch");
            var record=new ConsumerRecord<String,String>((String)row.get("topic"),((Number)row.get("partition_number")).intValue(),((Number)row.get("record_offset")).longValue(),(String)row.get("message_key"),payload);
            String status=RecordProcessor.process(processor,record);
            if(!status.equals("ACCEPTED"))throw new IllegalStateException("Replay validation rejected journal entry; inspect contract/version without deleting receipts");
            var stored=target.queryForMap("SELECT fingerprint,fingerprint_version FROM domain_events WHERE event_id=?",row.get("event_id"));
            if(!hash.equals(stored.get("fingerprint")) || !row.get("fingerprint_version").equals(stored.get("fingerprint_version")))throw new IllegalStateException("Replay canonicalization/version mismatch");
            manifest.append(row.get("event_id")).append(':').append(hash).append('\n');events++;
        }
        long total=target.queryForObject("SELECT count(*) FROM domain_events",Long.class);
        if(events!=total)throw new IllegalStateException("Replay event set mismatch");
        return new Result(through,events,total,EventFingerprints.sha256(manifest.toString()));
    }
}
