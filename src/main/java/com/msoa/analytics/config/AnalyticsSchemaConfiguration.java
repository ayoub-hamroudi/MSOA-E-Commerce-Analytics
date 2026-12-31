package com.msoa.analytics.config;

import com.msoa.analytics.event.CatalogEventParser;
import com.msoa.analytics.persistence.SqliteSchemaMigrator;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.PlatformTransactionManager;

@Configuration(proxyBeanMethods = false)
public class AnalyticsSchemaConfiguration {
    @Bean
    public SmartInitializingSingleton analyticsSchemaInitializer(JdbcTemplate jdbc,
            PlatformTransactionManager transactions, CatalogEventParser parser,
            @Value("${analytics.migration.allow-legacy:false}") boolean allowLegacy) {
        // Invoked before SmartLifecycle Kafka listeners start; a failure aborts startup.
        return () -> new SqliteSchemaMigrator(jdbc, transactions, parser).migrateToLatest(allowLegacy);
    }
}
