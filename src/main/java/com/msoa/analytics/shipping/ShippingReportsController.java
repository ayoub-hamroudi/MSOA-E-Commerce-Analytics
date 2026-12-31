package com.msoa.analytics.shipping;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;
import org.springframework.http.HttpStatus;
import java.util.*;
@RestController
@ConditionalOnProperty(name="analytics.shipping.reports-enabled",havingValue="true")
@RequestMapping("/analytics/shipping")
public class ShippingReportsController {
    private final ShippingProjectionRepository repository;
    public ShippingReportsController(ShippingProjectionRepository repository){this.repository=repository;}
    @GetMapping("/stats") public Map<String,Object> stats(){return repository.statistics();}
    @GetMapping("/events") public Map<String,Object> events(@RequestParam(defaultValue="50") int limit,@RequestParam(required=false) Long beforeReceiptId){return page(null,limit,beforeReceiptId);}
    @GetMapping("/{id}/history") public Map<String,Object> history(@PathVariable String id,@RequestParam(defaultValue="50") int limit,@RequestParam(required=false) Long beforeReceiptId){
        try{if(!UUID.fromString(id).toString().equals(id))throw new IllegalArgumentException();}
        catch(IllegalArgumentException e){throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"Canonical shipment UUID required");}
        return page(id,limit,beforeReceiptId);
    }
    private Map<String,Object> page(String id,int limit,Long cursor){
        if(limit<1 || limit>100 || (cursor!=null && cursor<1))throw new ResponseStatusException(HttpStatus.BAD_REQUEST,"limit 1..100 and positive cursor required");
        return repository.events(id,limit,cursor);
    }
}
