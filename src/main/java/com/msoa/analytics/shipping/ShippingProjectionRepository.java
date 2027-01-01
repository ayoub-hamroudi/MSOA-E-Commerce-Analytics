package com.msoa.analytics.shipping;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import java.time.Instant;
import java.util.*;
@Repository
public class ShippingProjectionRepository {
    public static final String ORDERING="Kafka receipt order; no business revision; last observed status is not authoritative Shipping state";
    private final JdbcTemplate jdbc;
    public ShippingProjectionRepository(JdbcTemplate jdbc){this.jdbc=jdbc;}
    public void project(ShipmentEvent e,long receipt){
        var flags=new ArrayList<String>();var before=e.data().before();var after=e.data().after();
        var past=jdbc.queryForList("SELECT o.*,r.topic,r.partition_number FROM shipping_observations o JOIN received_records r ON r.id=o.received_record_id WHERE shipment_id=? ORDER BY o.received_record_id DESC LIMIT 1",e.aggregateId());
        if(past.isEmpty()){if(before!=null)flags.add("MISSING_CREATION");}
        else {
            var last=past.get(0);
            if(before==null)flags.add("CREATION_AFTER_OBSERVATIONS");
            else if(!before.status().equals(last.get("status")))flags.add("STATUS_CHAIN_MISMATCH");
            if(!after.orderId().equals(last.get("order_id")))flags.add("ORDER_ID_CHANGED");
            if(!after.createdAt().equals(Instant.parse((String)last.get("created_at"))))flags.add("CREATED_AT_CHANGED");
            int c=e.occurredAt().compareTo(Instant.parse((String)last.get("occurred_at")));
            if(c<0)flags.add("OCCURRED_AT_REGRESSION");if(c==0)flags.add("SAME_OCCURRED_AT");
            if(after.updatedAt().isBefore(Instant.parse((String)last.get("updated_at"))))flags.add("UPDATED_AT_REGRESSION");
            var coordinates=jdbc.queryForMap("SELECT topic,partition_number FROM received_records WHERE id=?",receipt);
            if(!last.get("topic").equals(coordinates.get("topic")) || !last.get("partition_number").equals(coordinates.get("partition_number")))flags.add("STREAM_COORDINATES_CHANGED");
        }
        if(after.updatedAt().isBefore(after.createdAt()))flags.add("UPDATED_BEFORE_CREATED");
        if(before!=null){
            if(after.updatedAt().isBefore(before.updatedAt()) && !flags.contains("UPDATED_AT_REGRESSION"))flags.add("UPDATED_AT_REGRESSION");
            if(after.updatedAt().equals(before.updatedAt()))flags.add("SAME_UPDATED_AT");
        }
        Long others=jdbc.queryForObject("SELECT count(*) FROM shipping_observations WHERE order_id=? AND shipment_id<>?",Long.class,after.orderId(),e.aggregateId());
        if(others>0)flags.add("ORDER_LINK_CONFLICT");
        jdbc.update("INSERT INTO shipping_observations(event_id,shipment_id,order_id,event_type,previous_status,status,created_at,updated_at,previous_updated_at,change_origin,occurred_at,quality_issues,received_record_id) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
            e.eventId().toString(),e.aggregateId(),after.orderId(),e.eventType(),before==null?null:before.status(),after.status(),after.createdAt().toString(),after.updatedAt().toString(),
            before==null?null:before.updatedAt().toString(),e.data().changeOrigin(),e.occurredAt().toString(),String.join(",",flags),receipt);
    }
    private long scalar(String sql){return jdbc.queryForObject(sql,Long.class);}
    @org.springframework.transaction.annotation.Transactional(readOnly=true)
    public Map<String,Object> statistics(){
        var result=new LinkedHashMap<String,Object>();
        result.put("createdShipmentsObserved",scalar("SELECT count(DISTINCT shipment_id) FROM shipping_observations WHERE event_type='ShipmentCreated'"));
        result.put("createdEventsObserved",scalar("SELECT count(*) FROM shipping_observations WHERE event_type='ShipmentCreated'"));
        result.put("statusChangesObserved",scalar("SELECT count(*) FROM shipping_observations WHERE event_type IN ('ShipmentStatusChanged','ShipmentUpdated')"));
        result.put("distinctShipmentsObserved",scalar("SELECT count(DISTINCT shipment_id) FROM shipping_observations"));
        result.put("distinctOrdersObserved",scalar("SELECT count(DISTINCT order_id) FROM shipping_observations"));
        result.put("shipmentsWithQualityWarnings",scalar("SELECT count(DISTINCT shipment_id) FROM shipping_observations WHERE quality_issues<>''"));
        result.put("ordersWithMultipleShipmentsObserved",scalar("SELECT count(*) FROM (SELECT order_id FROM shipping_observations GROUP BY order_id HAVING count(DISTINCT shipment_id)>1) AS conflicting_orders"));
        var statuses=new TreeMap<String,Long>();
        for(var row:jdbc.queryForList("SELECT status,count(*) AS n FROM shipping_observations o WHERE NOT EXISTS(SELECT 1 FROM shipping_observations newer WHERE newer.shipment_id=o.shipment_id AND newer.received_record_id>o.received_record_id) GROUP BY status"))statuses.put((String)row.get("status"),((Number)row.get("n")).longValue());
        var origins=new TreeMap<String,Long>();
        for(var row:jdbc.queryForList("SELECT COALESCE(change_origin,'NOT_OBSERVED') AS change_origin,count(*) AS n FROM shipping_observations WHERE event_type='ShipmentCreated' GROUP BY COALESCE(change_origin,'NOT_OBSERVED')"))origins.put((String)row.get("change_origin"),((Number)row.get("n")).longValue());
        result.put("shipmentsByLastObservedStatus",statuses);result.put("creationEventsByDeclaredOrigin",origins);result.put("orderingBasis",ORDERING);
        result.put("scope","Observed events only, possibly incomplete; declared RabbitMQ origin does not prove the Payments/RabbitMQ/Shipping workflow; not the Shipping database population or measured physical delivery time");return result;
    }
    public Map<String,Object> events(String shipmentId,int limit,Long beforeReceiptId){
        var args=new ArrayList<Object>();String where=" WHERE 1=1";
        if(shipmentId!=null){where+=" AND shipment_id=?";args.add(shipmentId);}
        if(beforeReceiptId!=null){where+=" AND received_record_id<?";args.add(beforeReceiptId);}
        args.add(limit);
        var rows=jdbc.queryForList("SELECT event_id,shipment_id,order_id,event_type,previous_status,status,created_at,updated_at,previous_updated_at,change_origin,occurred_at,quality_issues,received_record_id FROM shipping_observations"+where+" ORDER BY received_record_id DESC LIMIT ?",args.toArray());
        var result=new LinkedHashMap<String,Object>();result.put("items",rows);result.put("limit",limit);result.put("nextBeforeReceiptId",rows.size()==limit?rows.get(rows.size()-1).get("received_record_id"):null);result.put("orderingBasis",ORDERING);return result;
    }
}
