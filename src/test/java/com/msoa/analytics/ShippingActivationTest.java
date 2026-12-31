package com.msoa.analytics;
import com.msoa.analytics.shipping.*;
import com.msoa.analytics.auth.AuthRuntimeSettings;
import com.msoa.analytics.orders.OrderRuntimeSettings;
import com.msoa.analytics.config.DomainActivationConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;
class ShippingActivationTest {
    ShippingRuntimeSettings settings(String mode,boolean ready,boolean confirmed,boolean reports,String address){return new ShippingRuntimeSettings(mode,mode.equals("test")?"analytics-shipping-it-topic":"shipping-events",mode.equals("test")?"analytics-shipping-it-group":"shipping-analytics-v1",ready,confirmed,reports,address,"catalog-events","catalog-analytics-v1");}
    @Test void defaultsLeaveShippingConsumerAndReportsAbsent(){
        assertEquals(Set.of("catalog"),new DomainActivationConfiguration().enabledAnalyticsDomains("catalog"));assertThrows(IllegalStateException.class,()->new DomainActivationConfiguration().enabledAnalyticsDomains("catalog,shipping"));
        try(var context=new AnnotationConfigApplicationContext()){context.register(ShippingKafkaConfiguration.class,ShippingReportsController.class);context.refresh();assertTrue(context.getBeansOfType(ShippingEventConsumer.class).isEmpty());assertTrue(context.getBeansOfType(ShippingReportsController.class).isEmpty());}
    }
    @Test void productionRequiresBothOperatorConfirmations(){
        assertThrows(IllegalStateException.class,()->settings("production",false,true,false,"127.0.0.1").validate(true));assertThrows(IllegalStateException.class,()->settings("production",true,false,false,"127.0.0.1").validate(true));assertDoesNotThrow(()->settings("production",true,true,false,"127.0.0.1").validate(true));
    }
    @Test void testsRequireLoopbackPrivateNamesAndExplicitActivation(){
        assertDoesNotThrow(()->settings("test",false,false,false,"127.0.0.1").validate(true));assertThrows(IllegalStateException.class,()->settings("test",false,false,false,"0.0.0.0").validate(true));assertThrows(IllegalStateException.class,()->settings("test",false,false,false,"127.0.0.1").validate(false));
        assertThrows(IllegalStateException.class,()->new ShippingRuntimeSettings("test","shipping-events","shipping-analytics-v1",false,false,false,"127.0.0.1","catalog-events","catalog-analytics-v1").validate(true));
    }
    @Test void rejectsSharedCatalogAuthOrOrdersTopicAndGroup(){
        assertThrows(IllegalStateException.class,()->new ShippingRuntimeSettings("production","catalog-events","shipping-group",true,true,false,"127.0.0.1","catalog-events","catalog-analytics-v1").validate(true));
        assertThrows(IllegalStateException.class,()->new ShippingRuntimeSettings("production","shipping-events","catalog-analytics-v1",true,true,false,"127.0.0.1","catalog-events","catalog-analytics-v1").validate(true));
        var auth=new AuthRuntimeSettings("production","shipping-events","auth-group",true,true,false,"127.0.0.1","catalog-events","catalog-analytics-v1");
        assertThrows(IllegalStateException.class,()->new DomainActivationConfiguration(auth,OrderRuntimeSettings.disabled(),settings("production",true,true,false,"127.0.0.1")).enabledAnalyticsDomains("catalog,auth,shipping"));
        var orders=new OrderRuntimeSettings("production","order-events","shipping-analytics-v1",true,true,false,"127.0.0.1","catalog-events","catalog-analytics-v1");
        assertThrows(IllegalStateException.class,()->new DomainActivationConfiguration(AuthRuntimeSettings.disabled(),orders,settings("production",true,true,false,"127.0.0.1")).enabledAnalyticsDomains("catalog,orders,shipping"));
    }
    @Test void actualContextRefusesPublicShippingReports(){
        try(var context=new AnnotationConfigApplicationContext()){
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("unsafe",Map.of("analytics.shipping.reports-enabled","true","server.address","0.0.0.0")));
            context.register(AuthRuntimeSettings.class,OrderRuntimeSettings.class,ShippingRuntimeSettings.class,DomainActivationConfiguration.class);assertThrows(org.springframework.beans.BeansException.class,context::refresh);
        }
    }
    @Test void fourDomainsCanBeConfiguredExplicitlyWithIndependentResources(){
        var auth=new AuthRuntimeSettings("test","analytics-auth-it-topic","analytics-auth-it-group",false,false,false,"127.0.0.1","catalog-events","catalog-analytics-v1");
        var orders=new OrderRuntimeSettings("test","analytics-orders-it-topic","analytics-orders-it-group",false,false,false,"127.0.0.1","catalog-events","catalog-analytics-v1");
        assertEquals(Set.of("catalog","auth","orders","shipping"),new DomainActivationConfiguration(auth,orders,settings("test",false,false,false,"127.0.0.1")).enabledAnalyticsDomains("catalog,auth,orders,shipping"));
    }
}
