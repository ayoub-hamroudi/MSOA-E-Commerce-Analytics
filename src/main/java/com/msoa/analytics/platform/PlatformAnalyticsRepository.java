package com.msoa.analytics.platform;
import java.util.*;
import java.time.*;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Repository;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.annotation.Transactional;
import tools.jackson.databind.json.JsonMapper;

@Repository @Profile("mysql")
public class PlatformAnalyticsRepository {
    private final JdbcTemplate jdbc;private final JsonMapper json;
    public PlatformAnalyticsRepository(JdbcTemplate jdbc,JsonMapper json){this.jdbc=jdbc;this.json=json;}
    @Transactional(readOnly=true)
    public Map<String,Object> events(ReportFilter f){
        var args=new ArrayList<Object>();String where=f.where(args);args.add(f.limit());
        var rows=jdbc.query("SELECT e.event_id,e.source,e.event_type,e.aggregate_id,e.occurred_at,e.payload_json,e.received_record_id FROM domain_events e"+where+" ORDER BY e.received_record_id DESC LIMIT ?",(rs,n)->{
            var item=new LinkedHashMap<String,Object>();item.put("eventId",rs.getString(1));item.put("source",rs.getString(2));item.put("eventType",rs.getString(3));item.put("aggregateId",rs.getString(4));item.put("occurredAt",rs.getString(5));item.put("event",json.readTree(rs.getString(6)));item.put("receiptId",rs.getLong(7));return item;
        },args.toArray());
        var out=new LinkedHashMap<String,Object>();out.put("items",rows);out.put("limit",f.limit());out.put("nextBeforeReceiptId",rows.size()==f.limit()?rows.get(rows.size()-1).get("receiptId"):null);out.put("orderingBasis","receipt DESC; occurredAt filters use [from,to) at nanosecond precision");return out;
    }
    @Transactional(readOnly=true)
    public Map<String,Object> timeline(ReportFilter f){
        if(f.from()==null || f.to()==null || Duration.between(f.from(),f.to()).compareTo(Duration.ofDays(366))>0)throw new org.springframework.web.server.ResponseStatusException(org.springframework.http.HttpStatus.BAD_REQUEST,"Timeline needs from/to and at most 366 days");
        var args=new ArrayList<Object>();String where=f.where(args);
        var rows=jdbc.query("SELECT e.source,e.event_type,FLOOR(e.occurred_epoch_second/86400) AS epoch_day,count(*) FROM domain_events e"+where+" GROUP BY e.source,e.event_type,epoch_day ORDER BY epoch_day,e.source,e.event_type",(rs,n)->Map.<String,Object>of("source",rs.getString(1),"eventType",rs.getString(2),"utcDate",LocalDate.ofEpochDay(rs.getLong(3)).toString(),"uniqueEventsObserved",rs.getLong(4)),args.toArray());
        return Map.of("items",rows,"from",f.from().toString(),"toExclusive",f.to().toString(),"scope","Counts of observed accepted events, not business population or revenue");
    }
    @Transactional(readOnly=true)
    public Map<String,Object> metrics(){
        return Map.of("durableReceipts",jdbc.queryForList("SELECT d.source,r.status,count(*) AS receipts FROM received_records r JOIN receipt_domains d ON d.received_record_id=r.id GROUP BY d.source,r.status"),
            "lagAvailable",false,"scope","Persistent receipt counters; Kafka lag must be checked independently");
    }
    @Transactional(readOnly=true)
    public Map<String,Object> correlation(String order){
        var result=new LinkedHashMap<String,Object>();result.put("orderId",order);
        for(String domain:List.of("orders","shipping","payments")){
            String table=switch(domain){case "orders"->"order_observations";case "shipping"->"shipping_observations";default->"payment_observations";};
            var rows=jdbc.queryForList("SELECT event_id,status,occurred_at,quality_issues,received_record_id FROM "+table+" WHERE order_id=? ORDER BY received_record_id DESC LIMIT 1",order);
            result.put(domain,rows.isEmpty()?null:rows.get(0));
        }
        result.put("scope","Latest observations only; missing domains are null, not proof of an unpaid or unshipped order. No Saga actions or financial total.");return result;
    }
}
