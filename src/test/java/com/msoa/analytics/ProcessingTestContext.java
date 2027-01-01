package com.msoa.analytics;

import com.msoa.analytics.event.CatalogEventParser;
import com.msoa.analytics.service.EventProcessingService;
import com.msoa.analytics.repository.AnalyticsRepository;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import tools.jackson.databind.json.JsonMapper;
import javax.sql.DataSource;
import java.nio.file.Path;

final class ProcessingTestContext implements AutoCloseable {
    final AnnotationConfigApplicationContext context;
    final JdbcTemplate jdbc;
    final EventProcessingService service;
    final AnalyticsRepository repository;
    ProcessingTestContext(Path database) {
        var source = MysqlHistoricalTestSupport.source(database);
        jdbc = new JdbcTemplate(source);
        context = new AnnotationConfigApplicationContext();
        context.getEnvironment().getPropertySources().addFirst(new org.springframework.core.env.MapPropertySource(
                "isolated", java.util.Map.of("analytics.topic", "isolated-unit-topic")));
        context.registerBean(DataSource.class, () -> source);
        context.registerBean(JdbcTemplate.class, () -> jdbc);
        context.registerBean("transactionManager", JdbcTransactionManager.class, () -> new JdbcTransactionManager(source));
        context.registerBean(JsonMapper.class, () -> new JsonMapper());
        context.register(Transactions.class, CatalogEventParser.class, EventProcessingService.class, AnalyticsRepository.class,
                com.msoa.analytics.contract.EnvelopeReader.class,
                com.msoa.analytics.ingestion.EventDomainRegistry.class,
                com.msoa.analytics.projection.CatalogEventHandler.class);
        context.getEnvironment().setActiveProfiles("mysql");context.register(com.msoa.analytics.persistence.MySqlIngestionSupport.class);context.refresh();
        service = context.getBean(EventProcessingService.class);
        repository = context.getBean(AnalyticsRepository.class);
    }
    int count(String table) { return jdbc.queryForObject("SELECT count(*) FROM " + table, Integer.class); }
    public void close() { context.close(); }
    @Configuration(proxyBeanMethods = false) @EnableTransactionManagement
    static class Transactions {}
}
