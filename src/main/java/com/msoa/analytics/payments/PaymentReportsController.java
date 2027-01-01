package com.msoa.analytics.payments;
import java.util.*;
import org.springframework.context.annotation.Profile;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;
@RestController @Profile("mysql") @ConditionalOnProperty(name="analytics.payments.reports-enabled",havingValue="true")
@RequestMapping("/analytics/payments")
public class PaymentReportsController {
    private final PaymentAnalyticsService service;
    public PaymentReportsController(PaymentAnalyticsService service){this.service=service;}
    @GetMapping("/stats") public Map<String,Object> stats(){return service.statistics();}
    @GetMapping("/events") public Map<String,Object> events(@RequestParam(defaultValue="50")int limit,@RequestParam(required=false)Long beforeReceiptId,@RequestParam(required=false)String status){return page(null,status,limit,beforeReceiptId);}
    @GetMapping("/orders/{id}/history") public Map<String,Object> history(@PathVariable String id,@RequestParam(defaultValue="50")int limit,@RequestParam(required=false)Long beforeReceiptId,@RequestParam(required=false)String status){
        if(id.isBlank() || id.length()>128)throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Invalid order id");return page(id,status,limit,beforeReceiptId);
    }
    private Map<String,Object> page(String id,String status,int limit,Long before){
        if(limit<1 || limit>100 || before!=null && before<1 || status!=null && !Set.of("SUCCESS","REFUNDED").contains(status))throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Invalid Payment filter or cursor");
        return service.events(id,status,limit,before);
    }
}
