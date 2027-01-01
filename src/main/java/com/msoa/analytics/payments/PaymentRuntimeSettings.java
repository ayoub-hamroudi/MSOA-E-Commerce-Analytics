package com.msoa.analytics.payments;
import java.util.*;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import org.springframework.core.env.Environment;
@Component @Profile("mysql")
public class PaymentRuntimeSettings {
    private final Environment env;
    public PaymentRuntimeSettings(Environment env){this.env=env;}
    public String topic(){return env.getProperty("analytics.domains.payments.topic","payments-events");}
    public String group(){return env.getProperty("analytics.domains.payments.group-id","payments-analytics-v1");}
    public void validate(boolean enabled,Set<String> usedTopics,Set<String> usedGroups){
        String mode=env.getProperty("analytics.payments.mode","disabled");
        boolean reports=env.getProperty("analytics.payments.reports-enabled",Boolean.class,false);
        if(!Set.of("disabled","test","production").contains(mode))throw new IllegalStateException("Unsupported Payment mode");
        if(!enabled){if(!mode.equals("disabled") || reports)throw new IllegalStateException("Payment activation required");return;}
        if(mode.equals("disabled"))throw new IllegalStateException("Explicit Payment mode required");
        if(!topic().matches("[A-Za-z0-9._-]{1,249}") || Set.of(".","..").contains(topic()) || group().isBlank() || usedTopics.contains(topic()) || usedGroups.contains(group()))throw new IllegalStateException("Distinct valid Payment topic/group required");
        if(mode.equals("test") && (!topic().startsWith("analytics-payments-it-") || !group().startsWith("analytics-payments-it-")))throw new IllegalStateException("Isolated Payment test resources required");
        if(mode.equals("production") && (!env.getProperty("analytics.payments.producer-ready",Boolean.class,false) || !env.getProperty("analytics.payments.topic-confirmed",Boolean.class,false)))throw new IllegalStateException("Operator confirmation required for Payment source");
    }
}
