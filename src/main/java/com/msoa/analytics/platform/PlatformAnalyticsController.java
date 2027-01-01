package com.msoa.analytics.platform;
import java.util.*;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;
@RestController @Profile("mysql") @RequestMapping("/analytics")
public class PlatformAnalyticsController {
    private final PlatformAnalyticsRepository reports;private final CoverageService coverage;
    public PlatformAnalyticsController(PlatformAnalyticsRepository reports,CoverageService coverage){this.reports=reports;this.coverage=coverage;}
    @GetMapping("/overview")public Map<String,Object> overview(){return coverage.overview();}
    @GetMapping({"/platform/events","/platform/timeline"})
    public Map<String,Object> report(jakarta.servlet.http.HttpServletRequest request,
        @RequestParam(required=false)String domain,@RequestParam(required=false)String eventType,@RequestParam(required=false)String aggregateId,
        @RequestParam(required=false)String from,@RequestParam(required=false)String to,@RequestParam(required=false)String status,@RequestParam(required=false)String category,
        @RequestParam(defaultValue="50")int limit,@RequestParam(required=false)Long beforeReceiptId){
        var filter=ReportFilter.parse(domain,eventType,aggregateId,from,to,status,category,limit,beforeReceiptId);
        return request.getRequestURI().endsWith("/timeline")?reports.timeline(filter):reports.events(filter);
    }
    @GetMapping("/platform/metrics")public Map<String,Object> metrics(){return reports.metrics();}
    @GetMapping("/correlations/orders/{id}")public Map<String,Object> correlation(@PathVariable String id){
        if(id.isBlank() || id.length()>128)throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Invalid order id");return reports.correlation(id);
    }
}
