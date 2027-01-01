package com.msoa.analytics;

import com.msoa.analytics.shipping.*;
import com.msoa.analytics.auth.AuthProjectionRepository;
import com.msoa.analytics.orders.OrderProjectionRepository;
import com.msoa.analytics.repository.AnalyticsRepository;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfSystemProperty;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import tools.jackson.databind.json.JsonMapper;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.TimeUnit;
import static org.junit.jupiter.api.Assertions.*;
import static com.msoa.analytics.KafkaReplayIntegrationTest.await;
import static com.msoa.analytics.KafkaReplayIntegrationTest.committed;

/** Real private Kafka, synthetic Java producer. No Django, RabbitMQ or Payments execution. */
@EnabledIfSystemProperty(named="analytics.kafka.integration.bootstrap",matches=".+")
class ShippingKafkaIntegrationTest {
    @TempDir Path temporary;
    final String bootstrap=System.getProperty("analytics.kafka.integration.bootstrap");
    final String shippingTopic="analytics-shipping-it-"+EventFixtures.id();
    final String ordersTopic="analytics-orders-it-"+EventFixtures.id();
    final String authTopic="analytics-auth-it-"+EventFixtures.id();
    final String catalogTopic="analytics-catalog-it-"+EventFixtures.id();
    ConfigurableApplicationContext start(Path db,String group,String og,String ag,String cg){
        return new SpringApplicationBuilder(AnalyticsApplication.class).web(WebApplicationType.NONE).initializers(c->MysqlHistoricalTestSupport.configure(c,db)).run(
            "--spring.kafka.bootstrap-servers="+bootstrap,
            "--analytics.domains.enabled=catalog,auth,orders,shipping","--analytics.shipping.mode=test","--analytics.orders.mode=test","--analytics.auth.mode=test",
            "--analytics.domains.shipping.topic="+shippingTopic,"--analytics.domains.shipping.group-id="+group,
            "--analytics.domains.orders.topic="+ordersTopic,"--analytics.domains.orders.group-id="+og,
            "--analytics.domains.auth.topic="+authTopic,"--analytics.domains.auth.group-id="+ag,
            "--analytics.topic="+catalogTopic,"--spring.kafka.consumer.group-id="+cg,
            "--spring.kafka.listener.auto-startup=true","--logging.level.org.apache.kafka=WARN","--logging.level.org.springframework.kafka=WARN");
    }
    void send(KafkaProducer<String,String> p,String topic,String key,String payload)throws Exception{p.send(new ProducerRecord<>(topic,key,payload)).get(10,TimeUnit.SECONDS);}
    long count(JdbcTemplate jdbc,String table){return jdbc.queryForObject("SELECT count(*) FROM "+table,Long.class);}
    void finalAssertions(ConfigurableApplicationContext c){
        var jdbc=c.getBean(JdbcTemplate.class);var stats=c.getBean(ShippingProjectionRepository.class).statistics();
        assertEquals(14,count(jdbc,"received_records"));assertEquals(12,count(jdbc,"domain_events"));assertEquals(5,count(jdbc,"shipping_observations"));
        assertEquals(2L,stats.get("createdShipmentsObserved"));assertEquals(2L,stats.get("createdEventsObserved"));assertEquals(3L,stats.get("statusChangesObserved"));assertEquals(2L,stats.get("distinctShipmentsObserved"));
        assertEquals(2L,stats.get("distinctOrdersObserved"));assertEquals(1L,stats.get("shipmentsWithQualityWarnings"));assertEquals(0L,stats.get("ordersWithMultipleShipmentsObserved"));
        assertEquals(Map.of("IN_TRANSIT",1L,"PREPARING",1L),stats.get("shipmentsByLastObservedStatus"));assertEquals(Map.of("REST_CREATE",1L,"RABBITMQ_PAYMENT",1L),stats.get("creationEventsByDeclaredOrigin"));
        assertEquals(1L,c.getBean(AnalyticsRepository.class).statistics().get("acceptedEvents"));
        var auth=c.getBean(AuthProjectionRepository.class).statistics();for(String key:List.of("registeredUsersObserved","successfulLogins","failedLogins"))assertEquals(1L,auth.get(key));
        var orders=c.getBean(OrderProjectionRepository.class).statistics();for(String key:List.of("createdOrdersObserved","cancelledOrdersObserved","statusChangesObserved"))assertEquals(1L,orders.get(key));
    }
    @Test @Timeout(180)
    void realKafkaFourDomainsRollbackResumeAndReplayWithoutDjangoOrRabbitIntegration()throws Exception{
        var config=Map.<String,Object>of("bootstrap.servers",bootstrap,"key.serializer",StringSerializer.class,"value.serializer",StringSerializer.class,"acks","all","enable.idempotence",true);
        String group="analytics-shipping-it-group-"+EventFixtures.id(),og="analytics-orders-it-group-"+EventFixtures.id(),ag="analytics-auth-it-group-"+EventFixtures.id(),cg="analytics-catalog-it-group-"+EventFixtures.id();
        var partition=new TopicPartition(shippingTopic,0);Path first=temporary.resolve("first.db"),replay=temporary.resolve("replay.db");
        try(Admin admin=Admin.create(Map.of("bootstrap.servers",bootstrap));KafkaProducer<String,String> producer=new KafkaProducer<>(config)){
            admin.createTopics(List.of(shippingTopic,ordersTopic,authTopic,catalogTopic).stream().map(t->new NewTopic(t,1,(short)1).configs(Map.of("retention.ms","3600000"))).toList()).all().get(15,TimeUnit.SECONDS);
            System.out.println("B5_ISOLATED_SHIPPING_TOPIC="+shippingTopic);System.out.println("B5_ISOLATED_ORDERS_TOPIC="+ordersTopic);System.out.println("B5_ISOLATED_AUTH_TOPIC="+authTopic);System.out.println("B5_ISOLATED_CATALOG_TOPIC="+catalogTopic);
            String a=ShippingFixtures.SHIPMENT,b=EventFixtures.id(),oa=OrderFixtures.ORDER,ob=EventFixtures.id();
            String created=ShippingFixtures.event("ShipmentCreated",EventFixtures.id(),a,oa,null,"PREPARING","REST_CREATE",ShippingFixtures.CREATED,ShippingFixtures.CREATED,ShippingFixtures.CREATED);
            send(producer,shippingTopic,a,created);
            send(producer,shippingTopic,a,ShippingFixtures.event("ShipmentStatusChanged",EventFixtures.id(),a,oa,"PREPARING","SHIPPED","REST_STATUS","2026-12-09T12:01:00Z",ShippingFixtures.CREATED,"2026-12-09T12:01:00Z"));
            send(producer,shippingTopic,a,created);
            send(producer,shippingTopic,a,ShippingFixtures.mutate(ShippingFixtures.event("ShipmentCreated",EventFixtures.id()),"data.after.address","FORBIDDEN_TEST_MARKER"));
            send(producer,shippingTopic,b,ShippingFixtures.event("ShipmentStatusChanged",EventFixtures.id(),b,ob,"PREPARING","CANCELLED","REST_STATUS","2026-12-09T12:04:00Z",ShippingFixtures.CREATED,"2026-12-09T12:04:00Z"));
            send(producer,shippingTopic,b,ShippingFixtures.event("ShipmentCreated",EventFixtures.id(),b,ob,null,"PREPARING","RABBITMQ_PAYMENT","2026-12-09T12:03:00Z",ShippingFixtures.CREATED,ShippingFixtures.CREATED));
            for(String type:List.of("UserRegistered","LoginSucceeded","LoginFailed"))send(producer,authTopic,type.equals("LoginFailed")?AuthFixtures.ATTEMPT:AuthFixtures.USER,AuthFixtures.event(type,EventFixtures.id()));
            for(String type:List.of("OrderCreated","OrderStatusChanged","OrderCancelled"))send(producer,ordersTopic,OrderFixtures.ORDER,OrderFixtures.event(type,EventFixtures.id()));
            send(producer,catalogTopic,"42",EventFixtures.created());
            try(var context=start(first,group,og,ag,cg)){
                var jdbc=context.getBean(JdbcTemplate.class);await(()->count(jdbc,"received_records")==13);await(()->committed(admin,group,partition)==6);assertEquals(4,count(jdbc,"shipping_observations"));
                assertEquals(ShippingReceiptPayloadPolicy.REDACTED,jdbc.queryForObject("SELECT raw_payload FROM received_records WHERE topic=? AND status='REJECTED'",String.class,shippingTopic));
                jdbc.execute("CREATE TRIGGER interrupt_shipping BEFORE INSERT ON shipping_observations FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='isolated storage interruption'");
                send(producer,shippingTopic,a,ShippingFixtures.event("ShipmentStatusChanged",EventFixtures.id(),a,oa,"SHIPPED","IN_TRANSIT","REST_STATUS","2026-12-09T12:02:00Z","2026-12-09T12:01:00Z","2026-12-09T12:02:00Z"));
                var listener=context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer("shippingAnalytics");await(()->!listener.isRunning());
                assertEquals(6,committed(admin,group,partition));assertEquals(13,count(jdbc,"received_records"));assertEquals(4,count(jdbc,"shipping_observations"));
                System.out.println("B5_FAILURE_COMMITTED_OFFSET=6; receipt_count=13; shipping_projection_count=4");jdbc.execute("DROP TRIGGER interrupt_shipping");
            }
            try(var context=start(first,group,og,ag,cg)){
                var jdbc=context.getBean(JdbcTemplate.class);await(()->count(jdbc,"received_records")==14);await(()->committed(admin,group,partition)==7);finalAssertions(context);
                System.out.println("B5_RESUMED_COMMITTED_OFFSET=7");System.out.println("B5_KAFKA_OBSERVED_STATS="+new JsonMapper().writeValueAsString(context.getBean(ShippingProjectionRepository.class).statistics()));
            }
            for(int i=0;i<2;i++)try(var context=start(replay,"analytics-shipping-it-replay-"+EventFixtures.id(),"analytics-orders-it-replay-"+EventFixtures.id(),"analytics-auth-it-replay-"+EventFixtures.id(),"analytics-catalog-it-replay-"+EventFixtures.id())){
                var jdbc=context.getBean(JdbcTemplate.class);await(()->count(jdbc,"received_records")==14);await(()->committed(admin,context.getEnvironment().getProperty("analytics.domains.shipping.group-id"),partition)==7);finalAssertions(context);
            }
            System.out.println("B5_REPLAY_FRESH_AND_EXISTING_DATABASE=PASS; catalog_accepted=1; auth=1/1/1; orders=1/1/1; Django=NOT_VERIFIED; RabbitMQ=NOT_VERIFIED");
        }
    }
}
