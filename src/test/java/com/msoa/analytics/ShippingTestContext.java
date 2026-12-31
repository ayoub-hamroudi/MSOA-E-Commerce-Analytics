package com.msoa.analytics;

import com.msoa.analytics.auth.*;
import com.msoa.analytics.orders.*;
import com.msoa.analytics.shipping.*;
import com.msoa.analytics.contract.EnvelopeReader;
import com.msoa.analytics.event.CatalogEventParser;
import com.msoa.analytics.ingestion.*;
import com.msoa.analytics.persistence.SqliteSchemaMigrator;
import com.msoa.analytics.projection.CatalogEventHandler;
import com.msoa.analytics.repository.AnalyticsRepository;
import com.msoa.analytics.service.EventProcessingService;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;
import tools.jackson.databind.json.JsonMapper;
import javax.sql.DataSource;
import java.nio.file.Path;
import java.util.*;
import java.util.function.Supplier;

final class ShippingTestContext implements AutoCloseable {
    final AnnotationConfigApplicationContext context=new AnnotationConfigApplicationContext();
    final JdbcTemplate jdbc;
    final EventProcessingService service;
    final AnalyticsRepository catalog;
    final AuthProjectionRepository auth;
    final OrderProjectionRepository orders;
    final ShippingProjectionRepository shipping;
    ShippingTestContext(Path file) {
        var ds=new DriverManagerDataSource("jdbc:sqlite:"+file.toAbsolutePath()+"?foreign_keys=on");jdbc=new JdbcTemplate(ds);
        var mapper=new JsonMapper();var parser=new CatalogEventParser(mapper);var tx=new JdbcTransactionManager(ds);
        new SqliteSchemaMigrator(jdbc,tx,parser).migrateToLatest(true);
        shipping=new ShippingProjectionRepository(jdbc);orders=new OrderProjectionRepository(jdbc);auth=new AuthProjectionRepository(jdbc);var validator=new AuthEventValidator(mapper);
        List<EventDomainHandler> handlers=List.of(new CatalogEventHandler(parser,mapper,jdbc,"isolated-unit-topic"),
                new AuthEventHandler(AuthFixtures.AUTH_TOPIC,"User",Set.of("UserRegistered","LoginSucceeded"),validator,auth),
                new AuthEventHandler(AuthFixtures.AUTH_TOPIC,"AuthenticationAttempt",Set.of("LoginFailed"),validator,auth),
                new OrderEventHandler(OrderFixtures.TOPIC,new OrderEventValidator(mapper),orders),
                new ShippingEventHandler(ShippingFixtures.TOPIC,new ShipmentEventValidator(mapper),shipping));
        context.registerBean(DataSource.class,(Supplier<DataSource>)()->ds);
        context.registerBean(JdbcTemplate.class,(Supplier<JdbcTemplate>)()->jdbc);
        context.registerBean(JsonMapper.class,(Supplier<JsonMapper>)()->mapper);
        context.registerBean(CatalogEventParser.class,(Supplier<CatalogEventParser>)()->parser);
        context.registerBean("transactionManager",JdbcTransactionManager.class,(Supplier<JdbcTransactionManager>)()->tx);
        context.registerBean(EventDomainRegistry.class,(Supplier<EventDomainRegistry>)()->new EventDomainRegistry(handlers));
        context.registerBean(AuthReceiptPayloadPolicy.class,(Supplier<AuthReceiptPayloadPolicy>)()->new AuthReceiptPayloadPolicy(AuthFixtures.AUTH_TOPIC));
        context.registerBean(OrderReceiptPayloadPolicy.class,(Supplier<OrderReceiptPayloadPolicy>)()->new OrderReceiptPayloadPolicy(OrderFixtures.TOPIC));
        context.registerBean(ShippingReceiptPayloadPolicy.class,(Supplier<ShippingReceiptPayloadPolicy>)()->new ShippingReceiptPayloadPolicy(ShippingFixtures.TOPIC));
        context.register(ProcessingTestContext.Transactions.class,EnvelopeReader.class,EventProcessingService.class,AnalyticsRepository.class);
        context.refresh();service=context.getBean(EventProcessingService.class);catalog=context.getBean(AnalyticsRepository.class);
    }
    long count(String table) { return jdbc.queryForObject("SELECT count(*) FROM "+table,Long.class); }
    public void close() { context.close(); }
}
