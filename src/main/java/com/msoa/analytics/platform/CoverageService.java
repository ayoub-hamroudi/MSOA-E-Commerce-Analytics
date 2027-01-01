package com.msoa.analytics.platform;
import java.util.*;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.core.env.Environment;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.transaction.annotation.Transactional;

@Service @Profile("mysql")
public class CoverageService {
    private final JdbcTemplate jdbc;private final Environment env;private final KafkaListenerEndpointRegistry registry;
    public CoverageService(JdbcTemplate jdbc,Environment env,KafkaListenerEndpointRegistry registry){this.jdbc=jdbc;this.env=env;this.registry=registry;}
    @Transactional(readOnly=true)
    public Map<String,Object> overview(){
        Set<String> enabled=new HashSet<>(Arrays.asList(env.getProperty("analytics.domains.enabled","catalog").split(",")));var domains=new LinkedHashMap<String,Object>();
        for(String d:List.of("catalog","auth","orders","shipping","payments","inventory")){
            boolean blocked=Set.of("orders","inventory").contains(d);boolean configured=enabled.contains(d);
            var c=registry.getListenerContainer(d.equals("catalog")?"catalogAnalytics":d+"Analytics");boolean running=c!=null && c.isRunning();
            long count=0;Object last=null;
            if(!d.equals("inventory")){
                count=jdbc.queryForObject("SELECT count(*) FROM domain_events WHERE source=?",Long.class,ReportFilter.SOURCES.get(d));
                var rows=jdbc.queryForList("SELECT r.received_at FROM domain_events e JOIN received_records r ON r.id=e.received_record_id WHERE e.source=? ORDER BY r.id DESC LIMIT 1",ReportFilter.SOURCES.get(d));if(!rows.isEmpty())last=rows.get(0).get("received_at");
            }
            boolean verified=env.getProperty("analytics.validation."+d+"-producer-e2e",Boolean.class,false);
            var item=new LinkedHashMap<String,Object>();
            item.put("state",blocked?"BLOCKED":!configured?"DISABLED":!running?"CONSUMER_STOPPED":verified?"ACTIVE":"COMPATIBLE_NOT_E2E_TESTED");
            item.put("configured",configured);item.put("consumerRunning",running);item.put("producerE2eConfirmedByOperator",verified);
            item.put("observedAcceptedEvents",count==0?null:count);item.put("dataAvailability",count==0?"UNAVAILABLE":"OBSERVATIONS_ONLY");item.put("lastReceivedAt",last);
            item.put("reason",d.equals("inventory")?"No repository or event contract provided":d.equals("orders")?"Current Order producer absent; historical fixtures are not partner integration":"Observed stream may be incomplete; no source database backfill assumed");domains.put(d,item);
        }
        return Map.of("domains",domains,"scope","Domain coverage and observations, not six operational integrations or platform business totals");
    }
}
