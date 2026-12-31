package com.msoa.analytics;

import com.msoa.analytics.contract.*;
import com.msoa.analytics.event.*;
import com.msoa.analytics.ingestion.*;
import com.msoa.analytics.persistence.SqliteSchemaMigrator;
import com.msoa.analytics.projection.CatalogEventHandler;
import com.msoa.analytics.repository.AnalyticsRepository;
import com.msoa.analytics.service.EventProcessingService;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import javax.sql.DataSource;
import java.nio.file.Path;
import java.util.*;
import java.util.function.Supplier;

/** Synthetic plugins are test-only: no Auth/Orders/Shipping contract is activated. */
final class GlobalTestContext implements AutoCloseable {
    final AnnotationConfigApplicationContext context = new AnnotationConfigApplicationContext();
    final JdbcTemplate jdbc;
    final EventProcessingService service;
    final AnalyticsRepository repository;
    static final String CAT = "isolated-unit-topic";
    GlobalTestContext(Path path, boolean brokenFixture) {
        var source = new DriverManagerDataSource("jdbc:sqlite:" + path.toAbsolutePath() + "?foreign_keys=on");
        jdbc = new JdbcTemplate(source);
        var mapper = new JsonMapper(); var parser = new CatalogEventParser(mapper);
        var tx = new JdbcTransactionManager(source);
        new SqliteSchemaMigrator(jdbc, tx, parser).migrate(true);
        jdbc.execute("CREATE TABLE IF NOT EXISTS fixture_projection(source TEXT,aggregate_type TEXT,aggregate_id TEXT,applied_events INTEGER,last_event_id TEXT,PRIMARY KEY(source,aggregate_type,aggregate_id))");
        List<EventDomainHandler> handlers = List.of(new CatalogEventHandler(parser,mapper,jdbc,CAT),
                new FixtureHandler(jdbc,mapper,"fixture-orders","fixture-orders-topic",brokenFixture),
                new FixtureHandler(jdbc,mapper,"fixture-shipping","fixture-shipping-topic",false),
                new FixtureHandler(jdbc,mapper,"fixture-orders","fixture-orders-topic",false) {
                    public String aggregateType() { return "FixtureDifferentType"; }
                    public Set<String> eventTypes() { return Set.of("FixtureSecondObserved"); }
                });
        context.registerBean(DataSource.class,(Supplier<DataSource>) () -> source);
        context.registerBean(JdbcTemplate.class,(Supplier<JdbcTemplate>) () -> jdbc);
        context.registerBean(JsonMapper.class,(Supplier<JsonMapper>) () -> mapper);
        context.registerBean(CatalogEventParser.class,(Supplier<CatalogEventParser>) () -> parser);
        context.registerBean("transactionManager",JdbcTransactionManager.class,(Supplier<JdbcTransactionManager>) () -> tx);
        context.registerBean(EventDomainRegistry.class,(Supplier<EventDomainRegistry>) () -> new EventDomainRegistry(handlers));
        context.register(ProcessingTestContext.Transactions.class,EnvelopeReader.class,EventProcessingService.class,AnalyticsRepository.class);
        context.refresh();service=context.getBean(EventProcessingService.class);repository=context.getBean(AnalyticsRepository.class);
    }
    long count(String table) { return jdbc.queryForObject("SELECT count(*) FROM "+table,Long.class); }
    public void close() { context.close(); }
    record FixtureEvent(EventEnvelope envelope,String canonicalPayload) implements ValidatedDomainEvent {
        public String fingerprintVersion() { return "synthetic-test-v1"; }
    }
    static class FixtureHandler implements EventDomainHandler {
        final JdbcTemplate jdbc;final JsonMapper mapper;final String source,topic;final boolean broken;
        FixtureHandler(JdbcTemplate jdbc,JsonMapper mapper,String source,String topic,boolean broken) {
            this.jdbc=jdbc;this.mapper=mapper;this.source=source;this.topic=topic;this.broken=broken;
        }
        public String source(){return source;} public String topic(){return topic;}
        public String aggregateType(){return "FixtureEntity";}
        public Set<String> eventTypes(){return Set.of("FixtureObserved");}
        public ValidatedDomainEvent validate(EventEnvelope envelope,JsonNode original,String key) {
            if (!envelope.data().get("before").isNull() || !envelope.data().get("after").isObject()
                    || !envelope.data().at("/after/marker").isString()) throw new EventValidationException("INVALID_FIXTURE_DATA");
            return new FixtureEvent(envelope,mapper.writeValueAsString(envelope));
        }
        public void project(ValidatedDomainEvent event,long receipt) {
            var e=event.envelope();
            jdbc.update("INSERT INTO fixture_projection VALUES(?,?,?,1,?) ON CONFLICT(source,aggregate_type,aggregate_id) DO UPDATE SET applied_events=applied_events+1,last_event_id=excluded.last_event_id",
                    e.source(),e.aggregateType(),e.aggregateId(),e.eventId().toString());
            if(broken) throw new IllegalStateException("simulated projection interruption");
        }
    }
    static String fixture(String source,String id,String marker) {
        return "{\"schemaVersion\":1,\"eventId\":\""+id+"\",\"eventType\":\"FixtureObserved\",\"occurredAt\":\"2026-12-09T10:00:00Z\",\"source\":\""+source+"\",\"aggregateType\":\"FixtureEntity\",\"aggregateId\":\"1\",\"data\":{\"before\":null,\"after\":{\"marker\":\""+marker+"\"}}}";
    }
}
