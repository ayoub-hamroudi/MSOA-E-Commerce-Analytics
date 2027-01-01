package com.msoa.analytics;

import com.msoa.analytics.orders.*;
import com.msoa.analytics.auth.AuthProjectionRepository;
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

/** Synthetic Java producer on private Kafka. NOT the real Flask Orders producer. */
@EnabledIfSystemProperty(named="analytics.kafka.integration.bootstrap",matches=".+")
class OrderKafkaIntegrationTest {
    @TempDir Path temporary;
    final String bootstrap=System.getProperty("analytics.kafka.integration.bootstrap");
    final String ordersTopic="analytics-orders-it-"+EventFixtures.id();
    final String authTopic="analytics-auth-it-"+EventFixtures.id();
    final String catalogTopic="analytics-catalog-it-"+EventFixtures.id();
    ConfigurableApplicationContext start(Path db,String group,String authGroup,String catalogGroup) {
        return new SpringApplicationBuilder(AnalyticsApplication.class).web(WebApplicationType.NONE).initializers(c->MysqlHistoricalTestSupport.configure(c,db)).run(
            "--spring.kafka.bootstrap-servers="+bootstrap,
            "--analytics.domains.enabled=catalog,auth,orders","--analytics.orders.mode=test","--analytics.auth.mode=test",
            "--analytics.domains.orders.topic="+ordersTopic,"--analytics.domains.orders.group-id="+group,
            "--analytics.domains.auth.topic="+authTopic,"--analytics.domains.auth.group-id="+authGroup,
            "--analytics.topic="+catalogTopic,"--spring.kafka.consumer.group-id="+catalogGroup,
            "--spring.kafka.listener.auto-startup=true","--logging.level.org.apache.kafka=WARN","--logging.level.org.springframework.kafka=WARN");
    }
    void send(KafkaProducer<String,String> p,String topic,String key,String payload)throws Exception {
        p.send(new ProducerRecord<>(topic,key,payload)).get(10,TimeUnit.SECONDS);
    }
    long count(JdbcTemplate jdbc,String table){return jdbc.queryForObject("SELECT count(*) FROM "+table,Long.class);}
    void finalAssertions(ConfigurableApplicationContext c) {
        var jdbc=c.getBean(JdbcTemplate.class);var stats=c.getBean(OrderProjectionRepository.class).statistics();
        assertEquals(12,count(jdbc,"received_records"));assertEquals(10,count(jdbc,"domain_events"));assertEquals(6,count(jdbc,"order_observations"));
        assertEquals(2L,stats.get("createdOrdersObserved"));assertEquals(2L,stats.get("cancelledOrdersObserved"));assertEquals(2L,stats.get("statusChangesObserved"));
        assertEquals(2L,stats.get("distinctOrdersObserved"));assertEquals(1L,stats.get("ordersWithQualityWarnings"));
        assertEquals(Map.of("CANCELLED",1L,"PAID",1L),stats.get("ordersByLastObservedStatus"));
        assertEquals(6L,stats.get("standaloneEventsObserved"));assertEquals(0L,stats.get("nonStandaloneEventsObserved"));
        var auth=c.getBean(AuthProjectionRepository.class).statistics();
        for(String key:List.of("registeredUsersObserved","successfulLogins","failedLogins"))assertEquals(1L,auth.get(key));
        assertEquals(1L,c.getBean(AnalyticsRepository.class).statistics().get("acceptedEvents"));
    }
    @Test @Timeout(180)
    void realKafkaConsumesThreeDomainsRollsBackResumesAndReplaysWithSyntheticProducer()throws Exception {
        var config=Map.<String,Object>of("bootstrap.servers",bootstrap,"key.serializer",StringSerializer.class,"value.serializer",StringSerializer.class,"acks","all","enable.idempotence",true);
        String group="analytics-orders-it-group-"+EventFixtures.id(),ag="analytics-auth-it-group-"+EventFixtures.id(),cg="analytics-catalog-it-group-"+EventFixtures.id();
        var partition=new TopicPartition(ordersTopic,0);Path first=temporary.resolve("first.db"),replay=temporary.resolve("replay.db");
        try(Admin admin=Admin.create(Map.of("bootstrap.servers",bootstrap));KafkaProducer<String,String> producer=new KafkaProducer<>(config)) {
            admin.createTopics(List.of(ordersTopic,authTopic,catalogTopic).stream().map(t->new NewTopic(t,1,(short)1).configs(Map.of("retention.ms","3600000"))).toList()).all().get(15,TimeUnit.SECONDS);
            System.out.println("B4_ISOLATED_ORDERS_TOPIC="+ordersTopic);System.out.println("B4_ISOLATED_AUTH_TOPIC="+authTopic);System.out.println("B4_ISOLATED_CATALOG_TOPIC="+catalogTopic);
            String a=OrderFixtures.ORDER,b=EventFixtures.id(),created=OrderFixtures.event("OrderCreated",EventFixtures.id());
            send(producer,ordersTopic,a,created);
            send(producer,ordersTopic,a,OrderFixtures.event("OrderStatusChanged",EventFixtures.id()));
            send(producer,ordersTopic,a,OrderFixtures.event("OrderCancelled",EventFixtures.id(),a,"PAID","CANCELLED",true,"CANCEL_ROUTE","2026-12-09T12:02:00Z"));
            send(producer,ordersTopic,a,created);
            send(producer,ordersTopic,a,OrderFixtures.mutate(OrderFixtures.event("OrderCreated",EventFixtures.id()),"data.after.address","FORBIDDEN_TEST_MARKER"));
            send(producer,ordersTopic,b,OrderFixtures.event("OrderCancelled",EventFixtures.id(),b,"PENDING_PAYMENT","CANCELLED",true,"STATUS_PATCH","2026-12-09T12:04:00Z"));
            send(producer,ordersTopic,b,OrderFixtures.event("OrderCreated",EventFixtures.id(),b,null,"PENDING_PAYMENT",true,"CREATE","2026-12-09T12:03:00Z"));
            for(String type:List.of("UserRegistered","LoginSucceeded","LoginFailed"))send(producer,authTopic,type.equals("LoginFailed")?AuthFixtures.ATTEMPT:AuthFixtures.USER,AuthFixtures.event(type,EventFixtures.id()));
            send(producer,catalogTopic,"42",EventFixtures.created());
            try(var context=start(first,group,ag,cg)) {
                var jdbc=context.getBean(JdbcTemplate.class);await(()->count(jdbc,"received_records")==11);await(()->committed(admin,group,partition)==7);
                assertEquals(5,count(jdbc,"order_observations"));
                assertEquals(OrderReceiptPayloadPolicy.REDACTED,jdbc.queryForObject("SELECT raw_payload FROM received_records WHERE topic=? AND status='REJECTED'",String.class,ordersTopic));
                jdbc.execute("CREATE TRIGGER interrupt_orders BEFORE INSERT ON order_observations FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='isolated storage interruption'");
                send(producer,ordersTopic,b,OrderFixtures.event("OrderStatusChanged",EventFixtures.id(),b,"PENDING_PAYMENT","PAID",true,"STATUS_PATCH","2026-12-09T12:05:00Z"));
                var listener=context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer("ordersAnalytics");await(()->!listener.isRunning());
                assertEquals(7,committed(admin,group,partition));assertEquals(11,count(jdbc,"received_records"));assertEquals(5,count(jdbc,"order_observations"));
                System.out.println("B4_FAILURE_COMMITTED_OFFSET=7; receipt_count=11; projection_count=5");jdbc.execute("DROP TRIGGER interrupt_orders");
            }
            try(var context=start(first,group,ag,cg)) {
                var jdbc=context.getBean(JdbcTemplate.class);await(()->count(jdbc,"received_records")==12);await(()->committed(admin,group,partition)==8);finalAssertions(context);
                System.out.println("B4_RESUMED_COMMITTED_OFFSET=8");System.out.println("B4_KAFKA_OBSERVED_STATS="+new JsonMapper().writeValueAsString(context.getBean(OrderProjectionRepository.class).statistics()));
            }
            for(int i=0;i<2;i++)try(var context=start(replay,"analytics-orders-it-replay-"+EventFixtures.id(),"analytics-auth-it-replay-"+EventFixtures.id(),"analytics-catalog-it-replay-"+EventFixtures.id())) {
                var jdbc=context.getBean(JdbcTemplate.class);await(()->count(jdbc,"received_records")==12);
                await(()->committed(admin,context.getEnvironment().getProperty("analytics.domains.orders.group-id"),partition)==8);finalAssertions(context);
            }
            System.out.println("B4_REPLAY_FRESH_AND_EXISTING_DATABASE=PASS; catalog_accepted=1; auth_registered=1; auth_success=1; auth_failed=1");
        }
    }
}
