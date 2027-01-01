package com.msoa.analytics.platform;
import java.time.*;
import java.util.*;
import org.springframework.http.HttpStatus;
import org.springframework.web.server.ResponseStatusException;

public record ReportFilter(String domain,String type,String aggregateId,Instant from,Instant to,String status,String category,int limit,Long before) {
    public static final Map<String,String> SOURCES=Map.of("catalog","catalog-service","auth","auth-service","orders","orders-service","shipping","shipping-service","payments","payments-service");
    public static ReportFilter parse(String domain,String type,String id,String from,String to,String status,String category,int limit,Long before){
        if(domain!=null && !SOURCES.containsKey(domain) || limit<1 || limit>200 || before!=null && before<1 || id!=null && (id.isBlank() || id.length()>128) || type!=null && (type.isBlank() || type.length()>64))bad();
        Instant start=null,end=null;
        try{if(from!=null)start=Instant.parse(from);if(to!=null)end=Instant.parse(to);}catch(DateTimeException e){bad();}
        if(start!=null && end!=null && !start.isBefore(end))bad();
        if(category!=null && (!"catalog".equals(domain) || category.isBlank() || category.length()>1024))bad();
        if(status!=null){
            var allowed=Map.of("orders",Set.of("PENDING_PAYMENT","PAID","SHIPPED","DELIVERED","CANCELLED"),"shipping",Set.of("PREPARING","SHIPPED","IN_TRANSIT","DELIVERED","CANCELLED"),"payments",Set.of("SUCCESS","REFUNDED"));
            if(domain==null || !allowed.getOrDefault(domain,Set.of()).contains(status))bad();
        }
        return new ReportFilter(domain,type,id,start,end,status,category,limit,before);
    }
    private static void bad(){throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Invalid Analytics filter, UTC interval or cursor");}
    public String where(List<Object> args){
        String sql=" WHERE 1=1";
        if(domain!=null){sql+=" AND e.source=?";args.add(SOURCES.get(domain));}
        if(type!=null){sql+=" AND e.event_type=?";args.add(type);}
        if(aggregateId!=null){sql+=" AND e.aggregate_id=?";args.add(aggregateId);}
        if(from!=null){sql+=" AND (e.occurred_epoch_second,e.occurred_nano)>=(?,?)";args.add(from.getEpochSecond());args.add(from.getNano());}
        if(to!=null){sql+=" AND (e.occurred_epoch_second,e.occurred_nano)<(?,?)";args.add(to.getEpochSecond());args.add(to.getNano());}
        if(before!=null){sql+=" AND e.received_record_id<?";args.add(before);}
        if(status!=null){sql+=" AND JSON_VALUE(e.payload_json,'$.data.after.status')=?";args.add(status);}
        if(category!=null){sql+=" AND COALESCE(JSON_VALUE(e.payload_json,'$.data.after.category'),JSON_VALUE(e.payload_json,'$.data.before.category'))=?";args.add(category);}
        return sql;
    }
}
