package com.msoa.analytics;
import com.msoa.analytics.orders.*;
import com.msoa.analytics.auth.AuthRuntimeSettings;
import com.msoa.analytics.config.DomainActivationConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
class OrderActivationTest {
    OrderRuntimeSettings settings(String mode,boolean ready,boolean confirmed,boolean reports,String address){return new OrderRuntimeSettings(mode,mode.equals("test")?"analytics-orders-it-topic":"order-events",mode.equals("test")?"analytics-orders-it-group":"orders-analytics-v1",ready,confirmed,reports,address,"catalog-events","catalog-analytics-v1");}
    @Test void defaultsLeaveOrdersListenerAndReportsAbsent() {
        assertEquals(Set.of("catalog"),new DomainActivationConfiguration().enabledAnalyticsDomains("catalog"));
        assertThrows(IllegalStateException.class,()->new DomainActivationConfiguration().enabledAnalyticsDomains("catalog,orders"));
        try(var context=new AnnotationConfigApplicationContext()){context.register(OrdersKafkaConfiguration.class,OrdersReportsController.class);context.refresh();assertTrue(context.getBeansOfType(OrderEventConsumer.class).isEmpty());assertTrue(context.getBeansOfType(OrdersReportsController.class).isEmpty());}
    }
    @Test void productionRequiresBothOperatorConfirmations() {
        assertThrows(IllegalStateException.class,()->settings("production",false,true,false,"127.0.0.1").validate(true));
        assertThrows(IllegalStateException.class,()->settings("production",true,false,false,"127.0.0.1").validate(true));
        assertDoesNotThrow(()->settings("production",true,true,false,"127.0.0.1").validate(true));
    }
    @Test void testsRequirePrivateNamesLoopbackAndExplicitDomain() {
        assertDoesNotThrow(()->settings("test",false,false,false,"127.0.0.1").validate(true));
        assertThrows(IllegalStateException.class,()->settings("test",false,false,false,"0.0.0.0").validate(true));
        assertThrows(IllegalStateException.class,()->settings("test",false,false,false,"127.0.0.1").validate(false));
        assertThrows(IllegalStateException.class,()->new OrderRuntimeSettings("test","order-events","orders-analytics-v1",false,false,false,"127.0.0.1","catalog-events","catalog-analytics-v1").validate(true));
    }
    @Test void rejectsSharedCatalogAndAuthResources() {
        assertThrows(IllegalStateException.class,()->new OrderRuntimeSettings("production","catalog-events","orders-group",true,true,false,"127.0.0.1","catalog-events","catalog-analytics-v1").validate(true));
        assertThrows(IllegalStateException.class,()->new OrderRuntimeSettings("production","order-events","catalog-analytics-v1",true,true,false,"127.0.0.1","catalog-events","catalog-analytics-v1").validate(true));
        var auth=new AuthRuntimeSettings("production","order-events","auth-group",true,true,false,"127.0.0.1","catalog-events","catalog-analytics-v1");
        assertThrows(IllegalStateException.class,()->new DomainActivationConfiguration(auth,settings("production",true,true,false,"127.0.0.1")).enabledAnalyticsDomains("catalog,auth,orders"));
    }
    @Test void publicReportsRefuseActualContextStartup() {
        try(var context=new AnnotationConfigApplicationContext()) {
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("unsafe",Map.of("analytics.orders.reports-enabled","true","server.address","0.0.0.0")));
            context.register(AuthRuntimeSettings.class,OrderRuntimeSettings.class,DomainActivationConfiguration.class);
            assertThrows(org.springframework.beans.BeansException.class,context::refresh);
        }
    }
    @Test void allThreeDomainsCanBeExplicitlyConfiguredWithoutChangingAuthContract() {
        var auth=new AuthRuntimeSettings("test","analytics-auth-it-topic","analytics-auth-it-group",false,false,false,"127.0.0.1","catalog-events","catalog-analytics-v1");
        assertEquals(Set.of("catalog","auth","orders"),new DomainActivationConfiguration(auth,settings("test",false,false,false,"127.0.0.1")).enabledAnalyticsDomains("catalog,auth,orders"));
    }
}
