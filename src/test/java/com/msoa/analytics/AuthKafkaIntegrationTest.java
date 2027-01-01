package com.msoa.analytics;

import com.msoa.analytics.auth.AuthProjectionRepository;
import com.msoa.analytics.auth.AuthReceiptPayloadPolicy;
import com.msoa.analytics.repository.AnalyticsRepository;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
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

/** Real isolated Kafka, synthetic Java producer. This is NOT the Django producer. */
@EnabledIfSystemProperty(named="analytics.kafka.integration.bootstrap",matches=".+")
class AuthKafkaIntegrationTest {
    @TempDir Path temporary;
    final String bootstrap=System.getProperty("analytics.kafka.integration.bootstrap");
    final String authTopic="analytics-auth-it-"+EventFixtures.id();
    final String catalogTopic="analytics-catalog-it-"+EventFixtures.id();
    ConfigurableApplicationContext start(Path db,String authGroup,String catalogGroup) {
        return new SpringApplicationBuilder(AnalyticsApplication.class).web(WebApplicationType.NONE).initializers(c->MysqlHistoricalTestSupport.configure(c,db)).run(
                "--spring.kafka.bootstrap-servers="+bootstrap,
                "--analytics.domains.enabled=catalog,auth","--analytics.auth.mode=test",
                "--analytics.domains.auth.topic="+authTopic,"--analytics.domains.auth.group-id="+authGroup,
                "--analytics.topic="+catalogTopic,"--spring.kafka.consumer.group-id="+catalogGroup,
                "--spring.kafka.listener.auto-startup=true","--logging.level.org.apache.kafka=WARN",
                "--logging.level.org.springframework.kafka=WARN");
    }
    void send(KafkaProducer<String,String> producer,String topic,String key,String payload) throws Exception {
        producer.send(new ProducerRecord<>(topic,key,payload)).get(10,TimeUnit.SECONDS);
    }
    long count(JdbcTemplate jdbc,String table) { return jdbc.queryForObject("SELECT count(*) FROM "+table,Long.class); }
    @Test @Timeout(180)
    void producesConsumesPersistsResumesAndReplaysAuthWithoutDjangoOrCatalogRegression() throws Exception {
        var config=Map.<String,Object>of("bootstrap.servers",bootstrap,"key.serializer",StringSerializer.class,"value.serializer",StringSerializer.class,"acks","all","enable.idempotence",true);
        String group="analytics-auth-it-group-"+EventFixtures.id(),catGroup="analytics-catalog-it-group-"+EventFixtures.id();
        var partition=new TopicPartition(authTopic,0);Path first=temporary.resolve("first.db"),replay=temporary.resolve("replay.db");
        try(Admin admin=Admin.create(Map.of("bootstrap.servers",bootstrap));KafkaProducer<String,String> producer=new KafkaProducer<>(config)) {
            admin.createTopics(List.of(new NewTopic(authTopic,1,(short)1).configs(Map.of("retention.ms","3600000")),
                    new NewTopic(catalogTopic,1,(short)1).configs(Map.of("retention.ms","3600000")))).all().get(15,TimeUnit.SECONDS);
            System.out.println("B3_ISOLATED_AUTH_TOPIC="+authTopic);System.out.println("B3_ISOLATED_CATALOG_TOPIC="+catalogTopic);
            String registered=AuthFixtures.event("UserRegistered",EventFixtures.id());
            send(producer,authTopic,AuthFixtures.USER,registered);
            send(producer,authTopic,AuthFixtures.USER,AuthFixtures.event("LoginSucceeded",EventFixtures.id()));
            send(producer,authTopic,AuthFixtures.ATTEMPT,AuthFixtures.event("LoginFailed",EventFixtures.id()));
            send(producer,authTopic,AuthFixtures.USER,registered);
            send(producer,authTopic,AuthFixtures.USER,AuthFixtures.event("UserRegistered",EventFixtures.id()).replace("auth-service","unapproved-source"));
            send(producer,catalogTopic,"42",EventFixtures.created());
            try(var context=start(first,group,catGroup)) {
                var jdbc=context.getBean(JdbcTemplate.class);var auth=context.getBean(AuthProjectionRepository.class);
                await(()->count(jdbc,"received_records")==6);await(()->committed(admin,group,partition)==5);
                assertEquals(1L,auth.statistics().get("registeredUsersObserved"));assertEquals(1L,auth.statistics().get("successfulLogins"));assertEquals(1L,auth.statistics().get("failedLogins"));
                assertEquals(1L,context.getBean(AnalyticsRepository.class).statistics().get("acceptedEvents"));
                assertEquals(AuthReceiptPayloadPolicy.REDACTED,jdbc.queryForObject("SELECT raw_payload FROM received_records WHERE status='REJECTED'",String.class));
                jdbc.execute("CREATE TRIGGER interrupt_auth BEFORE INSERT ON auth_observations FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='isolated storage interruption'");
                send(producer,authTopic,AuthFixtures.USER,AuthFixtures.event("LoginSucceeded",EventFixtures.id()));
                var listener=context.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer("authAnalytics");
                await(()->!listener.isRunning());assertEquals(5,committed(admin,group,partition));assertEquals(6,count(jdbc,"received_records"));
                assertEquals(3,count(jdbc,"auth_observations"));jdbc.execute("DROP TRIGGER interrupt_auth");
            }
            try(var context=start(first,group,catGroup)) {
                var jdbc=context.getBean(JdbcTemplate.class);await(()->count(jdbc,"received_records")==7);await(()->committed(admin,group,partition)==6);
                assertEquals(4,count(jdbc,"auth_observations"));assertEquals(5,count(jdbc,"domain_events"));
                var stats=context.getBean(AuthProjectionRepository.class).statistics();assertEquals(2L,stats.get("successfulLogins"));
                System.out.println("B3_KAFKA_OBSERVED_STATS="+new JsonMapper().writeValueAsString(stats));
            }
            for(int i=0;i<2;i++)try(var context=start(replay,"analytics-auth-it-replay-"+EventFixtures.id(),"analytics-catalog-it-replay-"+EventFixtures.id())) {
                var jdbc=context.getBean(JdbcTemplate.class);await(()->count(jdbc,"received_records")==7);
                String replayGroup=context.getEnvironment().getProperty("analytics.domains.auth.group-id");
                await(()->committed(admin,replayGroup,partition)==6);
                assertEquals(4,count(jdbc,"auth_observations"));assertEquals(5,count(jdbc,"domain_events"));assertEquals(1,count(jdbc,"price_history"));
                assertEquals(1L,context.getBean(AuthProjectionRepository.class).statistics().get("registeredUsersObserved"));
                assertEquals(2L,context.getBean(AuthProjectionRepository.class).statistics().get("successfulLogins"));
                assertEquals(1L,context.getBean(AuthProjectionRepository.class).statistics().get("failedLogins"));
                assertEquals(1L,context.getBean(AnalyticsRepository.class).statistics().get("acceptedEvents"));
            }
        }
    }
}
