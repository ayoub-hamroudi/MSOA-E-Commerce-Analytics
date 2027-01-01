package com.msoa.analytics.config;
import com.msoa.analytics.persistence.MySqlSchemaMigrator;
import org.springframework.beans.factory.SmartInitializingSingleton;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.*;
import org.springframework.jdbc.core.JdbcTemplate;
@Configuration(proxyBeanMethods=false)
public class AnalyticsSchemaConfiguration {
 @Bean public SmartInitializingSingleton mysqlSchemaInitializer(JdbcTemplate jdbc,@Value("${analytics.mysql.migrate:false}")boolean migrate){
  return ()->{var m=new MySqlSchemaMigrator(jdbc);if(migrate)m.migrate();m.verify();};
 }
}
