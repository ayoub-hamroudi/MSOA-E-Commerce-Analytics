package com.msoa.analytics.payments;
import java.util.Map;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;
@Service @Profile("mysql")
public class PaymentAnalyticsService {
    private final PaymentProjectionRepository repository;
    public PaymentAnalyticsService(PaymentProjectionRepository repository){this.repository=repository;}
    @Transactional(readOnly=true) public Map<String,Object> statistics(){return repository.statistics();}
    @Transactional(readOnly=true) public Map<String,Object> events(String order,String status,int limit,Long before){return repository.events(order,status,limit,before);}
}
