package com.msoa.analytics;

import com.msoa.analytics.auth.*;
import com.msoa.analytics.config.DomainActivationConfiguration;
import org.junit.jupiter.api.Test;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.env.MapPropertySource;
import java.util.*;
import static org.junit.jupiter.api.Assertions.*;

class AuthActivationTest {
    AuthRuntimeSettings settings(String mode,boolean ready,boolean confirmed,boolean reports,String address) {
        return new AuthRuntimeSettings(mode,mode.equals("test")?"analytics-auth-it-settings":"auth-events",
                mode.equals("test")?"analytics-auth-it-group":"auth-analytics-v1",ready,confirmed,reports,address,"catalog-events","catalog-analytics-v1");
    }
    @Test void keepsAuthOffByDefaultAndRequiresExplicitIsolatedTestMode() {
        assertEquals(Set.of("catalog"),new DomainActivationConfiguration().enabledAnalyticsDomains("catalog"));
        assertThrows(IllegalStateException.class,()->new DomainActivationConfiguration().enabledAnalyticsDomains("catalog,auth"));
        assertEquals(Set.of("catalog","auth"),new DomainActivationConfiguration(settings("test",false,false,false,"127.0.0.1")).enabledAnalyticsDomains("catalog,auth"));
    }
    @Test void normalModeRequiresAcknowledgedRealProducerAndConfirmedTopic() {
        assertThrows(IllegalStateException.class,()->settings("production",false,true,false,"127.0.0.1").validate(true));
        assertThrows(IllegalStateException.class,()->settings("production",true,false,false,"127.0.0.1").validate(true));
        assertDoesNotThrow(()->settings("production",true,true,false,"127.0.0.1").validate(true));
    }
    @Test void rejectsSharedCatalogResourcesAndNonIsolatedTestResources() {
        assertThrows(IllegalStateException.class,()->new AuthRuntimeSettings("test","auth-events","auth-analytics-v1",false,false,false,"127.0.0.1","catalog-events","catalog-analytics-v1").validate(true));
        assertThrows(IllegalStateException.class,()->new AuthRuntimeSettings("production","catalog-events","new-group",true,true,false,"127.0.0.1","catalog-events","catalog-analytics-v1").validate(true));
        assertThrows(IllegalStateException.class,()->new AuthRuntimeSettings("production","auth-events","catalog-analytics-v1",true,true,false,"127.0.0.1","catalog-events","catalog-analytics-v1").validate(true));
    }
    @Test void reportsCannotBeExposedOnPublicBindBeforeCoordinatedAuthorization() {
        for(String address:List.of("0.0.0.0","192.0.2.1","::"))assertThrows(IllegalStateException.class,()->settings("disabled",false,false,true,address).validate(false));
        assertDoesNotThrow(()->settings("disabled",false,false,true,"127.0.0.1").validate(false));
    }
    @Test void catalogOnlyHasNoAuthListenerAndReportsAreAbsentByDefault() {
        try(var context=new AnnotationConfigApplicationContext()) {
            context.register(AuthKafkaConfiguration.class,AuthStatsController.class);context.refresh();
            assertTrue(context.getBeansOfType(AuthEventConsumer.class).isEmpty());assertTrue(context.getBeansOfType(AuthStatsController.class).isEmpty());
        }
    }
    @Test void applicationContextActuallyRefusesPublicAuthReportConfiguration() {
        try(var context=new AnnotationConfigApplicationContext()) {
            context.getEnvironment().getPropertySources().addFirst(new MapPropertySource("unsafe",Map.of("analytics.auth.reports-enabled","true","server.address","0.0.0.0")));
            context.register(AuthRuntimeSettings.class,com.msoa.analytics.orders.OrderRuntimeSettings.class,DomainActivationConfiguration.class);
            assertThrows(org.springframework.beans.BeansException.class,context::refresh);
        }
    }
}
