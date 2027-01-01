package com.msoa.analytics.orders;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import java.time.Instant;
import java.util.*;
@Repository
public class OrderProjectionRepository {
    public static final String ORDERING="Kafka receipt order; no business revision; last observed status is not authoritative current state";
    private final JdbcTemplate jdbc;
    public OrderProjectionRepository(JdbcTemplate jdbc) { this.jdbc=jdbc; }
    public void project(OrderEvent e,long receipt) {
        var issues=new ArrayList<String>();var before=e.data().before();var after=e.data().after();
        var past=jdbc.queryForList("SELECT o.*,r.topic,r.partition_number FROM order_observations o JOIN received_records r ON r.id=o.received_record_id WHERE o.order_id=? ORDER BY o.received_record_id DESC LIMIT 1",e.aggregateId());
        if(past.isEmpty()) { if(before!=null)issues.add("MISSING_CREATION"); }
        else {
            var last=past.get(0);
            if(before==null)issues.add("CREATION_AFTER_OBSERVATIONS");
            else if(!before.status().equals(last.get("status")))issues.add("STATUS_CHAIN_MISMATCH");
            int comparison=e.occurredAt().compareTo(Instant.parse((String)last.get("occurred_at")));
            if(comparison<0)issues.add("OCCURRED_AT_REGRESSION");
            if(comparison==0)issues.add("SAME_OCCURRED_AT");
            if(((Number)last.get("standalone")).intValue()!=(after.standalone()?1:0))issues.add("MODE_CHANGED");
            var coordinates=jdbc.queryForMap("SELECT topic,partition_number FROM received_records WHERE id=?",receipt);
            if(!last.get("topic").equals(coordinates.get("topic")) || !last.get("partition_number").equals(coordinates.get("partition_number")))issues.add("STREAM_COORDINATES_CHANGED");
        }
        jdbc.update("INSERT INTO order_observations(event_id,order_id,event_type,previous_status,status,total,standalone,change_origin,occurred_at,quality_issues,received_record_id) VALUES(?,?,?,?,?,?,?,?,?,?,?)",e.eventId().toString(),e.aggregateId(),e.eventType(),before==null?null:before.status(),after.status(),
            after.total().toPlainString(),after.standalone()?1:0,e.data().changeOrigin(),e.occurredAt().toString(),String.join(",",issues),receipt);
    }
    private long scalar(String sql) { return jdbc.queryForObject(sql,Long.class); }
    @org.springframework.transaction.annotation.Transactional(readOnly=true)
    public Map<String,Object> statistics() {
        var result=new LinkedHashMap<String,Object>();
        result.put("createdOrdersObserved",scalar("SELECT count(DISTINCT order_id) FROM order_observations WHERE event_type='OrderCreated'"));
        result.put("cancelledOrdersObserved",scalar("SELECT count(DISTINCT order_id) FROM order_observations WHERE event_type='OrderCancelled'"));
        result.put("statusChangesObserved",scalar("SELECT count(*) FROM order_observations WHERE event_type='OrderStatusChanged'"));
        result.put("distinctOrdersObserved",scalar("SELECT count(DISTINCT order_id) FROM order_observations"));
        result.put("createdEventsObserved",scalar("SELECT count(*) FROM order_observations WHERE event_type='OrderCreated'"));
        result.put("cancellationEventsObserved",scalar("SELECT count(*) FROM order_observations WHERE event_type='OrderCancelled'"));
        result.put("standaloneEventsObserved",scalar("SELECT count(*) FROM order_observations WHERE standalone=1"));
        result.put("nonStandaloneEventsObserved",scalar("SELECT count(*) FROM order_observations WHERE standalone=0"));
        result.put("ordersWithQualityWarnings",scalar("SELECT count(DISTINCT order_id) FROM order_observations WHERE quality_issues<>''"));
        var statuses=new TreeMap<String,Long>();
        for(var row:jdbc.queryForList("SELECT status,count(*) AS n FROM order_observations o WHERE NOT EXISTS(SELECT 1 FROM order_observations newer WHERE newer.order_id=o.order_id AND newer.received_record_id>o.received_record_id) GROUP BY status"))statuses.put((String)row.get("status"),((Number)row.get("n")).longValue());
        result.put("ordersByLastObservedStatus",statuses);result.put("orderingBasis",ORDERING);
        result.put("scope","Observed events only, possibly incomplete; standalone=false does not prove Inventory, Shipping or Payments integration; no revenue or collected payments metric");
        return result;
    }
    public Map<String,Object> events(String orderId,int limit,Long beforeReceiptId) {
        var args=new ArrayList<Object>();String where=" WHERE 1=1";
        if(orderId!=null) { where+=" AND order_id=?";args.add(orderId); }
        if(beforeReceiptId!=null) { where+=" AND received_record_id<?";args.add(beforeReceiptId); }
        args.add(limit);
        var rows=jdbc.queryForList("SELECT event_id,order_id,event_type,previous_status,status,total,standalone,change_origin,occurred_at,quality_issues,received_record_id FROM order_observations"+where+" ORDER BY received_record_id DESC LIMIT ?",args.toArray());
        var result=new LinkedHashMap<String,Object>();result.put("items",rows);result.put("limit",limit);
        result.put("nextBeforeReceiptId",rows.size()==limit?rows.get(rows.size()-1).get("received_record_id"):null);result.put("orderingBasis",ORDERING);return result;
    }
}
