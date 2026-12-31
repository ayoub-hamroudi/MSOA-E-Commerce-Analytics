package com.msoa.analytics.auth;

import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import java.util.Map;

@RestController
@ConditionalOnProperty(name="analytics.auth.reports-enabled",havingValue="true")
public class AuthStatsController {
    private final AuthProjectionRepository repository;
    public AuthStatsController(AuthProjectionRepository repository) { this.repository=repository; }
    @GetMapping("/analytics/auth/stats")
    public Map<String,Object> statistics() { return repository.statistics(); }
}
