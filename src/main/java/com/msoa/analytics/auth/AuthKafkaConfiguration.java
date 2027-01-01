package com.msoa.analytics.auth;

import com.msoa.analytics.ingestion.EventDomainHandler;
import com.msoa.analytics.service.EventProcessingService;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Conditional;
import tools.jackson.databind.json.JsonMapper;
import java.util.Set;

@Configuration(proxyBeanMethods = false)
@Conditional(AuthDomainEnabledCondition.class)
public class AuthKafkaConfiguration {
    @Bean public AuthEventValidator authEventValidator(JsonMapper mapper) { return new AuthEventValidator(mapper); }
    @Bean public EventDomainHandler authUserHandler(AuthRuntimeSettings settings,AuthEventValidator validator,AuthProjectionRepository repository) {
        return new AuthEventHandler(settings.topic(),"User",Set.of("UserRegistered","UserCreated","LoginSucceeded"),validator,repository);
    }
    @Bean public EventDomainHandler authAttemptHandler(AuthRuntimeSettings settings,AuthEventValidator validator,AuthProjectionRepository repository) {
        return new AuthEventHandler(settings.topic(),"AuthenticationAttempt",Set.of("LoginFailed"),validator,repository);
    }
    @Bean public AuthEventConsumer authEventConsumer(EventProcessingService service) { return new AuthEventConsumer(service); }
}
