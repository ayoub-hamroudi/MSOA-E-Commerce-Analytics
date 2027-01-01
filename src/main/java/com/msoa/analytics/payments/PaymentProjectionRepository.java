package com.msoa.analytics.payments;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Repository;
import org.springframework.jdbc.core.JdbcTemplate;
import java.time.Instant;
import java.math.BigDecimal;
import java.util.*;

@Repository @Profile("mysql")
public class PaymentProjectionRepository {
    private final JdbcTemplate jdbc;
    public PaymentProjectionRepository(JdbcTemplate jdbc){this.jdbc=jdbc;}
    public void project(PaymentEvent e,long receipt){
        var issues=new ArrayList<String>();
        var past=jdbc.queryForList("SELECT status,amount_exact,occurred_at FROM payment_observations WHERE order_id=? ORDER BY received_record_id DESC LIMIT 1",e.aggregateId());
        if(past.isEmpty() && e.eventType().equals("PaymentRefunded"))issues.add("MISSING_COMPLETION");
        if(!past.isEmpty()){
            var previous=past.get(0);
            if(e.occurredAt().compareTo(Instant.parse((String)previous.get("occurred_at")))<=0)issues.add("NON_INCREASING_EVENT_TIME");
            if(previous.get("status").equals("REFUNDED") && e.eventType().equals("PaymentCompleted"))issues.add("COMPLETION_AFTER_REFUND");
            if(new BigDecimal((String)previous.get("amount_exact")).compareTo(e.data().after().amount())!=0)issues.add("AMOUNT_CHANGED");
            if(previous.get("status").equals(e.data().after().status()))issues.add("REPEATED_STATUS_DIFFERENT_EVENT");
        }
        jdbc.update("INSERT INTO payment_observations(event_id,order_id,event_type,status,amount_exact,occurred_at,quality_issues,received_record_id) VALUES(?,?,?,?,?,?,?,?)",
            e.eventId().toString(),e.aggregateId(),e.eventType(),e.data().after().status(),e.data().after().amount().toPlainString(),e.occurredAt().toString(),String.join(",",issues),receipt);
    }
    public Map<String,Object> statistics(){
        var result=new LinkedHashMap<String,Object>();
        result.put("uniqueEventsObserved",jdbc.queryForObject("SELECT count(*) FROM payment_observations",Long.class));
        result.put("ordersWithPaymentObserved",jdbc.queryForObject("SELECT count(DISTINCT order_id) FROM payment_observations",Long.class));
        var counts=new TreeMap<String,Long>();
        jdbc.query("SELECT status,count(*) FROM payment_observations GROUP BY status",(org.springframework.jdbc.core.RowCallbackHandler)rs->counts.put(rs.getString(1),rs.getLong(2)));
        result.put("eventsByDeclaredStatus",counts);
        var latest=new TreeMap<String,Long>();
        jdbc.query("SELECT status,count(*) FROM payment_observations p WHERE NOT EXISTS(SELECT 1 FROM payment_observations n WHERE n.order_id=p.order_id AND n.received_record_id>p.received_record_id) GROUP BY status",(org.springframework.jdbc.core.RowCallbackHandler)rs->latest.put(rs.getString(1),rs.getLong(2)));
        result.put("ordersByLastObservedStatus",latest);
        result.put("failedPayments",null);result.put("currency",null);result.put("financialSettlementVerified",false);
        result.put("scope","Observed Payment declarations only. No failure events, currency, revenue or bank settlement contract; latest receipt is not authoritative financial state.");
        return result;
    }
    public Map<String,Object> events(String order,String status,int limit,Long before){
        var args=new ArrayList<Object>();String where=" WHERE 1=1";
        if(order!=null){where+=" AND order_id=?";args.add(order);}
        if(status!=null){where+=" AND status=?";args.add(status);}
        if(before!=null){where+=" AND received_record_id<?";args.add(before);}
        args.add(limit);
        var rows=jdbc.queryForList("SELECT event_id,order_id,event_type,status,amount_exact,occurred_at,quality_issues,received_record_id FROM payment_observations"+where+" ORDER BY received_record_id DESC LIMIT ?",args.toArray());
        var result=new LinkedHashMap<String,Object>();result.put("items",rows);result.put("limit",limit);result.put("nextBeforeReceiptId",rows.size()==limit?rows.get(rows.size()-1).get("received_record_id"):null);
        result.put("amountMeaning","Exact declared amount, currency unspecified; not bank settlement");return result;
    }
}
