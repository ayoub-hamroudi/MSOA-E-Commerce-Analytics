package com.msoa.analytics;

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
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import static com.msoa.analytics.EventFixtures.*;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfSystemProperty(named = "analytics.kafka.integration.bootstrap", matches = ".+")
class KafkaReplayIntegrationTest {
    @TempDir Path temporary;
    final String bootstrap = System.getProperty("analytics.kafka.integration.bootstrap");
    final String topic = "analytics-it-" + id();
    final String group = "analytics-it-group-" + id();

    ConfigurableApplicationContext start(Path database, String consumerGroup) {
        return new SpringApplicationBuilder(AnalyticsApplication.class).web(WebApplicationType.NONE).initializers(c->MysqlHistoricalTestSupport.configure(c,database)).run(

                "--spring.kafka.bootstrap-servers=" + bootstrap,
                "--spring.kafka.consumer.group-id=" + consumerGroup,
                "--analytics.topic=" + topic,
                "--spring.kafka.listener.auto-startup=true",
                "--logging.level.org.apache.kafka=WARN",
                "--logging.level.org.springframework.kafka=WARN");
    }

    @Test @Timeout(120)
    void consumesReplaysDeduplicatesAndResumesAfterPersistenceFailure() throws Exception {
        Path firstDatabase = temporary.resolve("first.db");
        Path replayDatabase = temporary.resolve("replay.db");
        var partition = new TopicPartition(topic, 0);
        try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap));
             KafkaProducer<String, String> producer = new KafkaProducer<>(Map.of(
                     "bootstrap.servers", bootstrap, "key.serializer", StringSerializer.class,
                     "value.serializer", StringSerializer.class, "acks", "all"))) {
            admin.createTopics(List.of(new NewTopic(topic, 1, (short) 1)
                    .configs(Map.of("retention.ms", "3600000")))).all().get(10, TimeUnit.SECONDS);
            System.out.println("ANALYTICS_ISOLATED_TEST_TOPIC=" + topic);
            for (String raw : List.of(created(), event("ProductUpdated", id(), "59.9"),
                    event("ProductDeleted", id(), "49.9"), created(), "bad-json",
                    "{\"eventId\":\"evt-001\",\"type\":\"ProductCreated\",\"productId\":101}")) send(producer, raw);
            try (var first = start(firstDatabase, group)) {
                var jdbc = first.getBean(JdbcTemplate.class);
                await(() -> count(jdbc, "received_records") == 6);
                assertEquals(3, count(jdbc, "business_events")); assertEquals(3, count(jdbc, "price_history"));
                await(() -> committed(admin, group, partition) == 6);
            }
            try (var restarted = start(firstDatabase, group)) {
                var jdbc = restarted.getBean(JdbcTemplate.class);
                send(producer, event("ProductCreated", id(), "69.9"));
                await(() -> count(jdbc, "received_records") == 7);
                assertEquals(4, count(jdbc, "business_events"));
                await(() -> committed(admin, group, partition) == 7);
                jdbc.execute("CREATE TRIGGER simulate_unavailable_storage BEFORE INSERT ON received_records FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='isolated storage interruption'");
                send(producer, event("ProductCreated", id(), "79.9"));
                var listener = restarted.getBean(KafkaListenerEndpointRegistry.class).getListenerContainer("catalogAnalytics");
                await(() -> !listener.isRunning());
                assertEquals(7, count(jdbc, "received_records"));
                assertEquals(7, committed(admin, group, partition));
                jdbc.execute("DROP TRIGGER simulate_unavailable_storage");
            }
            try (var resumed = start(firstDatabase, group)) {
                var jdbc = resumed.getBean(JdbcTemplate.class);
                await(() -> count(jdbc, "received_records") == 8);
                assertEquals(5, count(jdbc, "business_events"));
                await(() -> committed(admin, group, partition) == 8);
            }
            String replayGroup = "analytics-it-replay-" + id();
            try (var replay = start(replayDatabase, replayGroup)) {
                var jdbc = replay.getBean(JdbcTemplate.class);
                await(() -> count(jdbc, "received_records") == 8);
                assertEquals(5, count(jdbc, "business_events"));
                assertEquals(5, count(jdbc, "price_history"));
                assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM received_records WHERE status='DUPLICATE'", Integer.class));
                assertEquals(1, jdbc.queryForObject("SELECT count(*) FROM received_records WHERE status='LEGACY_DEMO'", Integer.class));
                await(() -> committed(admin, replayGroup, partition) == 8);
            }
            // A new group rereads every Kafka coordinate against the same replay database.
            String secondReplayGroup = "analytics-it-replay-" + id();
            try (var replayAgain = start(replayDatabase, secondReplayGroup)) {
                await(() -> committed(admin, secondReplayGroup, partition) == 8);
                var jdbc = replayAgain.getBean(JdbcTemplate.class);
                assertEquals(8, count(jdbc, "received_records"));
                assertEquals(5, count(jdbc, "business_events")); assertEquals(5, count(jdbc, "price_history"));
            }
        }
    }

    void send(KafkaProducer<String, String> producer, String raw) throws Exception {
        producer.send(new ProducerRecord<>(topic, "42", raw)).get(10, TimeUnit.SECONDS);
    }
    static int count(JdbcTemplate jdbc, String table) { return jdbc.queryForObject("SELECT count(*) FROM " + table, Integer.class); }
    static long committed(Admin admin, String group, TopicPartition partition) {
        try {
            var value = admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get(3, TimeUnit.SECONDS).get(partition);
            return value == null ? -1 : value.offset();
        } catch (Exception e) { return -1; }
    }
    static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(20).toNanos();
        while (System.nanoTime() < deadline) { if (condition.getAsBoolean()) return; Thread.sleep(50); }
        assertTrue(condition.getAsBoolean(), "Condition not reached within 20 seconds");
    }
}
