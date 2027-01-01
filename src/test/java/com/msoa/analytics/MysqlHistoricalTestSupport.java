package com.msoa.analytics;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.MapPropertySource;
import com.msoa.analytics.persistence.MySqlSchemaMigrator;
/** Path acts only as a stable restart identity; all pipeline persistence is actual MySQL. */
final class MysqlHistoricalTestSupport {
 private static final Map<Path,String> DATABASES=new ConcurrentHashMap<>();
 static DriverManagerDataSource source(Path path){
  String url=DATABASES.computeIfAbsent(path.toAbsolutePath(),key->{String u=MySqlTestContext.database();new MySqlSchemaMigrator(new JdbcTemplate(MySqlTestContext.source(u))).migrate();return u;});
  return MySqlTestContext.source(url);
 }
 static void configure(ConfigurableApplicationContext c,Path path){
  var ds=source(path);c.getEnvironment().setActiveProfiles("mysql");
  c.getEnvironment().getPropertySources().addFirst(new MapPropertySource("mysqlHistoricalFixture",Map.of(
   "spring.datasource.url",ds.getUrl(),"spring.datasource.username",System.getenv("ANA01_MYSQL_USER"),"spring.datasource.password",System.getenv("ANA01_MYSQL_PASSWORD"),
   "analytics.security.jwt-secret-base64",Base64.getEncoder().encodeToString("synthetic-ana02-historical-key-32bytes".getBytes(java.nio.charset.StandardCharsets.UTF_8)))));
 }
}
