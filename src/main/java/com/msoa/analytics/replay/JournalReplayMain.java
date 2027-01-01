package com.msoa.analytics.replay;
import com.msoa.analytics.AnalyticsApplication;
import com.msoa.analytics.service.EventProcessingService;
import java.util.Map;
import org.springframework.boot.*;
import org.springframework.core.env.MapPropertySource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** Offline entry point. Source should be a backed-up MySQL copy; credentials are environment-only. */
public final class JournalReplayMain {
    public static void main(String[] args){
        var app=new SpringApplication(AnalyticsApplication.class);app.setWebApplicationType(WebApplicationType.NONE);
        app.setAdditionalProfiles("mysql");
        app.addInitializers(c->c.getEnvironment().getPropertySources().addFirst(new MapPropertySource("offlineReplay",Map.of(
            "spring.profiles.active","mysql","spring.kafka.listener.auto-startup","false","analytics.mysql.migrate","false","analytics.replay.offline","true"))));
        try(var context=app.run(args)){
            String url=required("ANALYTICS_REPLAY_SOURCE_URL");
            if(!url.startsWith("jdbc:mysql:"))throw new IllegalArgumentException("MySQL source required; SQLite transfer belongs to separate migration procedure");
            var source=new DriverManagerDataSource(url,required("ANALYTICS_REPLAY_SOURCE_USER"),required("ANALYTICS_REPLAY_SOURCE_PASSWORD"));
            String trust=System.getenv("ANALYTICS_REPLAY_SOURCE_TRUSTSTORE_URL");
            if(trust!=null){
                var properties=new java.util.Properties();properties.setProperty("trustCertificateKeyStoreUrl",trust);properties.setProperty("trustCertificateKeyStoreType","PKCS12");
                properties.setProperty("trustCertificateKeyStorePassword",required("ANALYTICS_REPLAY_SOURCE_TRUSTSTORE_PASSWORD"));source.setConnectionProperties(properties);
            }
            long through=Long.parseLong(required("ANALYTICS_REPLAY_THROUGH_RECEIPT"));
            var result=new JournalRebuilder(new JdbcTemplate(source),context.getBean(JdbcTemplate.class),context.getBean(EventProcessingService.class)).rebuild(through,Boolean.parseBoolean(System.getenv("ANALYTICS_REPLAY_RESUME")));
            System.out.println("replay_result events="+result.journalEvents()+" targetEvents="+result.targetEvents()+" throughReceipt="+result.throughReceipt()+" identityDigest="+result.identityDigest());
        }
    }
    private static String required(String key){String value=System.getenv(key);if(value==null || value.isBlank())throw new IllegalArgumentException("Missing environment variable "+key);return value;}
}
