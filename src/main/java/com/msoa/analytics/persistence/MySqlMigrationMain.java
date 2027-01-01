package com.msoa.analytics.persistence;
import java.nio.file.*;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DriverManagerDataSource;

/** Dedicated migration identity; runtime identity only needs SELECT/INSERT/UPDATE/DELETE. */
public final class MySqlMigrationMain {
    public static void main(String[] args)throws java.io.IOException {
        String url=required("ANALYTICS_MYSQL_URL"),user=required("ANALYTICS_MYSQL_USER");
        if(!url.startsWith("jdbc:mysql:"))throw new IllegalArgumentException("MySQL URL required");
        String file=System.getenv("ANALYTICS_MYSQL_PASSWORD_FILE");
        String password=file==null?required("ANALYTICS_MYSQL_PASSWORD"):Files.readString(Path.of(file));
        var dataSource=new DriverManagerDataSource(url,user,password);
        String trust=System.getenv("ANALYTICS_MYSQL_TRUSTSTORE_URL");
        if(trust!=null){
            var properties=new java.util.Properties();properties.setProperty("trustCertificateKeyStoreUrl",trust);properties.setProperty("trustCertificateKeyStoreType","PKCS12");
            String trustFile=System.getenv("ANALYTICS_MYSQL_TRUSTSTORE_PASSWORD_FILE");
            properties.setProperty("trustCertificateKeyStorePassword",trustFile==null?required("ANALYTICS_MYSQL_TRUSTSTORE_PASSWORD"):Files.readString(Path.of(trustFile)));
            dataSource.setConnectionProperties(properties);
        }
        var jdbc=new JdbcTemplate(dataSource);new MySqlSchemaMigrator(jdbc).migrate();new MySqlSchemaMigrator(jdbc).verify();
        System.out.println("mysql_schema_verified version=3; no historical data imported");
    }
    private static String required(String key){String s=System.getenv(key);if(s==null || s.isBlank())throw new IllegalArgumentException("Missing "+key);return s;}
}
