package com.msoa.analytics.orders;

import org.springframework.context.annotation.Condition;
import org.springframework.context.annotation.ConditionContext;
import org.springframework.core.type.AnnotatedTypeMetadata;
import java.util.Arrays;

public class OrderDomainEnabledCondition implements Condition {
    public boolean matches(ConditionContext context, AnnotatedTypeMetadata metadata) {
        return Arrays.stream(context.getEnvironment().getProperty("analytics.domains.enabled","catalog").split(","))
                .map(String::strip).anyMatch("orders"::equals);
    }
}
