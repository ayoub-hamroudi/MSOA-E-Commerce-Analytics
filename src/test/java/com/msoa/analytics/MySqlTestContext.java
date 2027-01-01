package com.msoa.analytics;
import java.util.*;
import javax.sql.DataSource;
import org.springframework.context.annotation.*;
import org.springframework.core.env.MapPropertySource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.support.JdbcTransactionManager;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import tools.jackson.databind.json.JsonMapper;
import com.msoa.analytics.service.EventProcessingService;
import com.msoa.analytics.event.CatalogEventParser;
import com.msoa.analytics.contract.EnvelopeReader;
import com.msoa.analytics.ingestion.*;
import com.msoa.analytics.projection.CatalogEventHandler;
import com.msoa.analytics.auth.*;
import com.msoa.analytics.orders.*;
import com.msoa.analytics.shipping.*;
import com.msoa.analytics.payments.*;
import com.msoa.analytics.persistence.*;

final class MySqlTestContext implements AutoCloseable {
    static String database(){
        if(!"true".equals(System.getenv("ANA01_TESTS_ISOLATED")))throw new IllegalStateException("Explicit isolated test environment required");
        String base=System.getenv("ANA01_MYSQL_BASE_URL");if(base==null || !base.startsWith("jdbc:mysql://127.0.0.1:"))throw new IllegalStateException("Only isolated loopback MySQL test endpoint allowed");
        String name="ana01_it_"+UUID.randomUUID().toString().replace("-","");
        new JdbcTemplate(source(base)).execute("CREATE DATABASE `"+name+"` CHARACTER SET utf8mb4 COLLATE utf8mb4_bin");
        return base.substring(0,base.lastIndexOf('/')+1)+name+base.substring(base.indexOf('?'));
    }
    static DriverManagerDataSource source(String url){return new DriverManagerDataSource(url,System.getenv("ANA01_MYSQL_USER"),System.getenv("ANA01_MYSQL_PASSWORD"));}
    final String url;final AnnotationConfigApplicationContext context;final JdbcTemplate jdbc,adminJdbc;final EventProcessingService service;
    MySqlTestContext(){this(ProducerContractFixtures.PAYMENTS_TOPIC);}
    MySqlTestContext(String paymentTopic){
        url=database();adminJdbc=new JdbcTemplate(source(url));new MySqlSchemaMigrator(adminJdbc).migrate();
        var ds=new DriverManagerDataSource(url,System.getenv("ANA01_MYSQL_RUNTIME_USER"),System.getenv("ANA01_MYSQL_RUNTIME_PASSWORD"));jdbc=new JdbcTemplate(ds);
        context=new AnnotationConfigApplicationContext();context.getEnvironment().setActiveProfiles("mysql");
        context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("isolated",Map.of("analytics.topic","isolated-unit-topic")));
        context.registerBean(DataSource.class,()->ds);context.registerBean(JdbcTemplate.class,()->jdbc);
        context.registerBean("transactionManager",JdbcTransactionManager.class,()->new JdbcTransactionManager(ds));context.registerBean(JsonMapper.class,()->new JsonMapper());
        context.register(Transactions.class,CatalogEventParser.class,EnvelopeReader.class,EventProcessingService.class,MySqlIngestionSupport.class,
            com.msoa.analytics.repository.AnalyticsRepository.class,AuthProjectionRepository.class,OrderProjectionRepository.class,ShippingProjectionRepository.class,PaymentProjectionRepository.class,PaymentAnalyticsService.class,com.msoa.analytics.platform.PlatformAnalyticsRepository.class);
        context.registerBean(EventDomainRegistry.class,()->{
            var mapper=context.getBean(JsonMapper.class);var auth=new AuthEventValidator(mapper);var shipping=new ShipmentEventValidator(mapper);var payments=new PaymentEventValidator(mapper);var repo=context.getBean(PaymentProjectionRepository.class);
            EventDomainHandler payment=new EventDomainHandler(){
                public String source(){return "payments-service";}public String topic(){return paymentTopic;}public String aggregateType(){return "Payment";}public Set<String> eventTypes(){return Set.of("PaymentCompleted","PaymentRefunded");}
                public ValidatedDomainEvent validate(com.msoa.analytics.contract.EventEnvelope e,tools.jackson.databind.JsonNode n,String k){return payments.validate(e,n);}
                public void project(ValidatedDomainEvent e,long id){repo.project(((PaymentEventValidator.ValidatedPayment)e).event(),id);}
            };
            return new EventDomainRegistry(List.of(new CatalogEventHandler(context.getBean(CatalogEventParser.class),mapper,jdbc,"isolated-unit-topic"),
                new AuthEventHandler(AuthFixtures.AUTH_TOPIC,"User",Set.of("UserRegistered","UserCreated","LoginSucceeded"),auth,context.getBean(AuthProjectionRepository.class)),
                new AuthEventHandler(AuthFixtures.AUTH_TOPIC,"AuthenticationAttempt",Set.of("LoginFailed"),auth,context.getBean(AuthProjectionRepository.class)),
                new OrderEventHandler(OrderFixtures.TOPIC,new OrderEventValidator(mapper),context.getBean(OrderProjectionRepository.class)),
                new ShippingEventHandler(ShippingFixtures.TOPIC,shipping,context.getBean(ShippingProjectionRepository.class)),payment));
        });
        context.refresh();service=context.getBean(EventProcessingService.class);
    }
    long count(String table){return jdbc.queryForObject("SELECT count(*) FROM "+table,Long.class);}
    public void close(){context.close();} // Keep isolated evidence databases; never drop a historical database.
    @Configuration(proxyBeanMethods=false) @EnableTransactionManagement static class Transactions{}
}
