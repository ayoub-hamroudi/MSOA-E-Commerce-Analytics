package com.msoa.analytics.controller;

import com.msoa.analytics.repository.AnalyticsRepository;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import java.util.Map;

@RestController
@RequestMapping("/analytics")
public class AnalyticsController {
    private final AnalyticsRepository repository;
    private final KafkaListenerEndpointRegistry registry;
    public AnalyticsController(AnalyticsRepository repository, KafkaListenerEndpointRegistry registry) {
        this.repository = repository; this.registry = registry;
    }

    @GetMapping("/events")
    public Map<String, Object> events(@RequestParam(defaultValue = "50") int limit, @RequestParam(defaultValue = "0") int offset) {
        validatePage(limit, offset); return Map.of("items", repository.events(limit, offset), "limit", limit, "offset", offset);
    }
    @GetMapping("/stats")
    public Map<String, Object> statistics() { return repository.statistics(); }
    @GetMapping("/event-types")
    public Map<String, Long> types() { return repository.distribution(); }
    @GetMapping("/products/{id}/prices")
    public Map<String, Object> prices(@PathVariable Long id, @RequestParam(defaultValue = "50") int limit,
                                     @RequestParam(defaultValue = "0") int offset) {
        validatePage(limit, offset);
        return Map.of("productId", id.toString(), "items", repository.prices(id.toString(), limit, offset), "limit", limit, "offset", offset);
    }
    @GetMapping("/invalid-events")
    public Map<String, Object> invalid(@RequestParam(defaultValue = "50") int limit, @RequestParam(defaultValue = "0") int offset) {
        validatePage(limit, offset); return Map.of("items", repository.invalid(limit, offset), "limit", limit, "offset", offset);
    }
    @GetMapping("/status")
    public Map<String, Object> status() {
        var container = registry.getListenerContainer("catalogAnalytics");
        return Map.of("consumerRunning", container != null && container.isRunning(),
                "meaning", "Container lifecycle only; not a guarantee of broker reachability or zero lag");
    }
    private void validatePage(int limit, int offset) {
        if (limit < 1 || limit > 200 || offset < 0)
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "limit must be 1..200 and offset >= 0");
    }
}
