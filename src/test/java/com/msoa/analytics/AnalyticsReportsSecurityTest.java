package com.msoa.analytics;
import java.util.*;
import java.net.*;
import java.net.http.*;
import java.time.Instant;
import javax.crypto.spec.SecretKeySpec;
import com.nimbusds.jose.jwk.source.ImmutableSecret;
import com.msoa.analytics.service.EventProcessingService;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.springframework.boot.*;
import org.springframework.boot.web.server.context.WebServerApplicationContext;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.MapPropertySource;
import org.springframework.security.oauth2.jwt.*;
import org.springframework.security.oauth2.jose.jws.MacAlgorithm;
import tools.jackson.databind.json.JsonMapper;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named="ANA01_TESTS_ISOLATED",matches="true") @TestInstance(TestInstance.Lifecycle.PER_CLASS)
class AnalyticsReportsSecurityTest {
    ConfigurableApplicationContext context;int port;byte[] key=new byte[32];final HttpClient http=HttpClient.newHttpClient();
    @BeforeAll void start(){
        new java.security.SecureRandom().nextBytes(key);String url=MySqlTestContext.database();
        Map<String,Object> props=new HashMap<>();props.put("server.port","0");props.put("server.address","127.0.0.1");
        props.put("spring.datasource.url",url);props.put("spring.datasource.username",System.getenv("ANA01_MYSQL_USER"));props.put("spring.datasource.password",System.getenv("ANA01_MYSQL_PASSWORD"));
        props.put("analytics.security.jwt-secret-base64",Base64.getEncoder().encodeToString(key));props.put("spring.kafka.listener.auto-startup","false");
        props.put("analytics.mysql.migrate","true"); // Fresh, explicitly isolated test schema only.
        props.put("analytics.domains.enabled","catalog,auth,shipping,payments");
        for(String d:List.of("auth","shipping","payments")){
            props.put("analytics."+d+".mode","production");props.put("analytics."+d+".producer-ready","true");props.put("analytics."+d+".topic-confirmed","true");props.put("analytics."+d+".reports-enabled","true");
        }
        var app=new SpringApplication(AnalyticsApplication.class);app.setAdditionalProfiles("mysql");
        app.addInitializers(c->c.getEnvironment().getPropertySources().addFirst(new MapPropertySource("isolatedSecurityTest",props)));
        context=app.run();port=((WebServerApplicationContext)context).getWebServer().getPort();
        var service=context.getBean(EventProcessingService.class);
        service.process(new org.apache.kafka.clients.consumer.ConsumerRecord<>("catalog-events",0,0,"42",EventFixtures.created()));
    }
    @AfterAll void stop(){if(context!=null)context.close();}
    String token(Object role,boolean expired,boolean expPresent,byte[] signingKey){
        var claims=JwtClaimsSet.builder().subject("synthetic-ana01-user").issuedAt(Instant.now().minusSeconds(expired?600:1));
        if(expPresent)claims.expiresAt(Instant.now().plusSeconds(expired?-300:300));if(role!=null)claims.claim("role",role);
        return new NimbusJwtEncoder(new ImmutableSecret<>(new SecretKeySpec(signingKey,"HmacSHA256")))
            .encode(JwtEncoderParameters.from(JwsHeader.with(MacAlgorithm.HS256).build(),claims.build())).getTokenValue();
    }
    HttpResponse<String> get(String path,String token)throws Exception {
        var request=HttpRequest.newBuilder(URI.create("http://127.0.0.1:"+port+path)).GET();if(token!=null)request.header("Authorization","Bearer "+token);return http.send(request.build(),HttpResponse.BodyHandlers.ofString());
    }
    @Test void anonymousAndCustomerCannotReadReportsEvenDirectly()throws Exception {
        assertEquals(401,get("/analytics/overview",null).statusCode());
        assertEquals(403,get("/analytics/overview",token("CUSTOMER",false,true,key)).statusCode());
        for(Object role:List.of(List.of("ADMIN"),42))assertEquals(403,get("/analytics/stats",token(role,false,true,key)).statusCode());
        assertEquals(403,get("/analytics/stats",token(null,false,true,key)).statusCode());
    }
    @Test void malformedUnsignedExpiredAndMissingExpiryAreRejected()throws Exception {
        assertEquals(401,get("/analytics/stats","not-a-jwt").statusCode());
        assertEquals(401,get("/analytics/stats",token("ADMIN",true,true,key)).statusCode());
        assertEquals(401,get("/analytics/stats",token("ADMIN",false,false,key)).statusCode());
        var other=new byte[32];new java.security.SecureRandom().nextBytes(other);assertEquals(401,get("/analytics/stats",token("ADMIN",false,true,other)).statusCode());
    }
    @Test void adminReadsCompatibleApisButRawReportsStayClosed()throws Exception {
        String admin=token("aDmIn",false,true,key);
        for(String path:List.of("/analytics/stats","/analytics/events","/analytics/auth/stats","/analytics/shipping/stats","/analytics/payments/stats","/analytics/platform/metrics"))assertEquals(200,get(path,admin).statusCode(),path);
        assertEquals(403,get("/analytics/invalid-events",admin).statusCode());
        assertEquals(400,get("/analytics/platform/events?domain=payments&status=FAILED",admin).statusCode());
        assertEquals(400,get("/analytics/platform/timeline",admin).statusCode());
        assertEquals(200,get("/analytics/platform/events?domain=catalog&category=Accessories",admin).statusCode());
    }
    @Test void coverageDoesNotTurnUnavailableInventoryOrOrdersIntoZero()throws Exception {
        var response=get("/analytics/overview",token("ADMIN",false,true,key));assertEquals(200,response.statusCode());
        var n=new JsonMapper().readTree(response.body());assertEquals("BLOCKED",n.path("domains").path("inventory").path("state").asString());
        assertTrue(n.path("domains").path("inventory").path("observedAcceptedEvents").isNull());assertEquals("BLOCKED",n.path("domains").path("orders").path("state").asString());
        assertEquals(200,get("/analytics/health",null).statusCode());
    }
}
