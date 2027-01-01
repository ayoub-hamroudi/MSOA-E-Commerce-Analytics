package com.msoa.analytics;

import java.util.*;
import java.util.concurrent.TimeUnit;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.*;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.*;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.*;
import com.msoa.analytics.ingestion.RecordProcessor;
import static org.junit.jupiter.api.Assertions.*;

/** Actual Kafka + MySQL, synthetic producer using the Payment wire contract, not partner E2E. */
@EnabledIfEnvironmentVariable(named="ANA01_TESTS_ISOLATED",matches="true")
@EnabledIfSystemProperty(named="analytics.kafka.integration.bootstrap",matches=".+")
class MySqlKafkaIntegrationTest {
    final String bootstrap=System.getProperty("analytics.kafka.integration.bootstrap");
    KafkaMessageListenerContainer<String,String> listener(MySqlTestContext t,String topic,String group){
        var props=new ContainerProperties(topic);props.setGroupId(group);props.setAckMode(ContainerProperties.AckMode.RECORD);props.setSyncCommits(true);
        var consumer=new com.msoa.analytics.payments.PaymentConfiguration.PaymentConsumer(t.service);
        props.setMessageListener((MessageListener<String,String>)consumer::receive);
        var factory=new DefaultKafkaConsumerFactory<String,String>(Map.of("bootstrap.servers",bootstrap,"key.deserializer",StringDeserializer.class,"value.deserializer",StringDeserializer.class,"enable.auto.commit",false,"auto.offset.reset","earliest"));
        var c=new KafkaMessageListenerContainer<>(factory,props);c.setCommonErrorHandler(new CommonContainerStoppingErrorHandler());c.start();return c;
    }
    @Test @Timeout(120) void kafkaAckFollowsMysqlCommitAndFailedWriteIsRetriedAfterRestart()throws Exception {
        String topic="analytics-payments-it-ana01-"+EventFixtures.id(),group="analytics-payments-it-ana01-"+EventFixtures.id();
        try(var admin=Admin.create(Map.of("bootstrap.servers",bootstrap));var t=new MySqlTestContext(topic)){
            admin.createTopics(List.of(new NewTopic(topic,1,(short)1).configs(Map.of("retention.ms","3600000")))).all().get(15,TimeUnit.SECONDS);
            var producerProps=new Properties();producerProps.put("bootstrap.servers",bootstrap);producerProps.put("key.serializer",StringSerializer.class);producerProps.put("value.serializer",StringSerializer.class);producerProps.put("acks","all");
            try(var producer=new KafkaProducer<String,String>(producerProps)){
                String raw=ProducerContractFixtures.payment("PaymentCompleted",EventFixtures.id(),"15.1234567890123456789","2026-12-09T12:00:00Z");
                var c=listener(t,topic,group);
                try{
                    producer.send(new ProducerRecord<>(topic,OrderFixtures.ORDER,raw)).get(10,TimeUnit.SECONDS);
                    KafkaReplayIntegrationTest.await(()->t.count("payment_observations")==1);
                    KafkaReplayIntegrationTest.await(()->KafkaReplayIntegrationTest.committed(admin,group,new TopicPartition(topic,0))==1);
                    t.adminJdbc.execute("ALTER TABLE payment_observations ADD CONSTRAINT ana01_kafka_fail CHECK (event_type='PaymentCompleted')");
                    producer.send(new ProducerRecord<>(topic,OrderFixtures.ORDER,ProducerContractFixtures.payment("PaymentRefunded",EventFixtures.id(),"15.1234567890123456789","2026-12-09T12:01:00Z"))).get(10,TimeUnit.SECONDS);
                    KafkaReplayIntegrationTest.await(()->!c.isRunning());assertEquals(1,t.count("domain_events"));assertEquals(1,KafkaReplayIntegrationTest.committed(admin,group,new TopicPartition(topic,0)));
                    t.adminJdbc.execute("ALTER TABLE payment_observations DROP CHECK ana01_kafka_fail");
                }finally{c.stop();}
                var restarted=listener(t,topic,group);
                try{
                    KafkaReplayIntegrationTest.await(()->t.count("payment_observations")==2);
                    KafkaReplayIntegrationTest.await(()->KafkaReplayIntegrationTest.committed(admin,group,new TopicPartition(topic,0))==2);assertEquals(2,t.count("domain_events"));
                    producer.send(new ProducerRecord<>(topic,OrderFixtures.ORDER,raw)).get(10,TimeUnit.SECONDS);
                    KafkaReplayIntegrationTest.await(()->KafkaReplayIntegrationTest.committed(admin,group,new TopicPartition(topic,0))==3);assertEquals(2,t.count("payment_observations"));assertEquals(3,t.count("received_records"));
                }finally{restarted.stop();}
                // Kafka replay on a fresh MySQL DB/new group, without resetting the first group.
                try(var replay=new MySqlTestContext(topic)){
                    String replayGroup="analytics-payments-it-ana01-replay-"+EventFixtures.id();var consumer=listener(replay,topic,replayGroup);
                    try{KafkaReplayIntegrationTest.await(()->KafkaReplayIntegrationTest.committed(admin,replayGroup,new TopicPartition(topic,0))==3);assertEquals(2,replay.count("domain_events"));assertEquals(3,replay.count("received_records"));}
                    finally{consumer.stop();}
                }
            }
        }
    }
}
