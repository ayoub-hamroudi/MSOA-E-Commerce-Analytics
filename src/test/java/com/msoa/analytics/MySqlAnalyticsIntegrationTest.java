package com.msoa.analytics;
import java.util.*;
import java.util.concurrent.*;
import org.junit.jupiter.api.*;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import com.msoa.analytics.platform.*;
import com.msoa.analytics.persistence.*;
import com.msoa.analytics.payments.*;
import com.msoa.analytics.replay.*;
import static org.junit.jupiter.api.Assertions.*;

@EnabledIfEnvironmentVariable(named="ANA01_TESTS_ISOLATED",matches="true")
class MySqlAnalyticsIntegrationTest {
    String payment(String type){return ProducerContractFixtures.payment(type,EventFixtures.id(),"12345678901234567890.12345678901234567890123456789","2026-12-09T12:00:00.123456789Z");}
    @Test void catalogAuthShippingOrdersPaymentUseRealMySqlAndKeepExactValues(){
        try(var t=new MySqlTestContext()){
            assertEquals("ACCEPTED",t.service.process(EventFixtures.record(0,EventFixtures.created())));
            assertEquals("ACCEPTED",t.service.process(new ConsumerRecord<>(AuthFixtures.AUTH_TOPIC,0,0,AuthFixtures.USER,ProducerContractFixtures.authCreated(EventFixtures.id()))));
            assertEquals("ACCEPTED",t.service.process(ShippingFixtures.record(0,ProducerContractFixtures.shipping("ShipmentCreated",EventFixtures.id()))));
            assertEquals("ACCEPTED",t.service.process(ShippingFixtures.record(1,ProducerContractFixtures.shipping("ShipmentUpdated",EventFixtures.id()))));
            assertEquals("ACCEPTED",t.service.process(OrderFixtures.record(0,OrderFixtures.event("OrderCreated",EventFixtures.id()))));
            assertEquals("ACCEPTED",t.service.process(ProducerContractFixtures.paymentRecord(0,payment("PaymentCompleted"))));
            assertEquals("ACCEPTED",t.service.process(ProducerContractFixtures.paymentRecord(1,payment("PaymentRefunded"))));
            assertEquals(7,t.count("domain_events"));assertEquals(2,t.count("payment_observations"));
            assertNull(t.jdbc.queryForObject("SELECT change_origin FROM shipping_observations LIMIT 1",String.class));
            assertEquals(123456789,t.jdbc.queryForObject("SELECT occurred_nano FROM domain_events WHERE source='payments-service' LIMIT 1",Integer.class));
            assertEquals("12345678901234567890.12345678901234567890123456789",t.jdbc.queryForObject("SELECT amount_exact FROM payment_observations LIMIT 1",String.class));
            var stats=t.context.getBean(PaymentAnalyticsService.class).statistics();assertNull(stats.get("failedPayments"));assertNull(stats.get("currency"));assertEquals(false,stats.get("financialSettlementVerified"));
            assertEquals(1L,t.context.getBean(com.msoa.analytics.auth.AuthProjectionRepository.class).statistics().get("registeredUsersObserved"));
            assertEquals(1L,t.context.getBean(com.msoa.analytics.shipping.ShippingProjectionRepository.class).statistics().get("statusChangesObserved"));
            new MySqlSchemaMigrator(t.jdbc).migrate();assertEquals(7,t.count("domain_events"));
        }
    }
    @Test void duplicatesConflictsAndConcurrentTransactionsHaveOneEffect()throws Exception {
        try(var t=new MySqlTestContext()){
            String raw=payment("PaymentCompleted");var pool=Executors.newFixedThreadPool(6);
            try{
                var tasks=new ArrayList<Callable<String>>();for(int i=0;i<6;i++){long offset=i;tasks.add(()->t.service.process(ProducerContractFixtures.paymentRecord(offset,raw)));}
                var statuses=new ArrayList<String>();for(var f:pool.invokeAll(tasks))statuses.add(f.get(20,TimeUnit.SECONDS));
                assertEquals(1,statuses.stream().filter("ACCEPTED"::equals).count());assertEquals(5,statuses.stream().filter("DUPLICATE"::equals).count());
                assertEquals(1,t.count("payment_observations"));assertEquals(6,t.count("received_records"));
                assertEquals("REJECTED",t.service.process(ProducerContractFixtures.paymentRecord(6,raw.replace("PaymentCompleted","PaymentRefunded").replace("SUCCESS","REFUNDED"))));
                String prior=t.jdbc.queryForObject("SELECT status FROM received_records WHERE record_offset=0",String.class);
                assertEquals(prior,t.service.process(ProducerContractFixtures.paymentRecord(0,raw))); // same coordinates, unchanged receipt
            }finally{pool.shutdownNow();}
        }
    }
    @Test void rollbackIncludesReceiptJournalAndProjectionThenAllowsResume(){
        try(var t=new MySqlTestContext()){
            t.adminJdbc.execute("ALTER TABLE payment_observations ADD CONSTRAINT ana01_fail CHECK (amount_exact IS NULL)");
            String raw=payment("PaymentCompleted");assertThrows(org.springframework.dao.DataAccessException.class,()->t.service.process(ProducerContractFixtures.paymentRecord(0,raw)));
            assertEquals(0,t.count("received_records"));assertEquals(0,t.count("domain_events"));
            t.adminJdbc.execute("ALTER TABLE payment_observations DROP CHECK ana01_fail");assertEquals("ACCEPTED",t.service.process(ProducerContractFixtures.paymentRecord(0,raw)));assertEquals(1,t.count("payment_observations"));
        }
    }
    @Test void mysqlFiltersUseNanosecondsBoundariesStatusCategoryAndSafeParameters(){
        try(var t=new MySqlTestContext()){
            t.service.process(ProducerContractFixtures.paymentRecord(0,payment("PaymentCompleted")));
            t.service.process(EventFixtures.record(0,EventFixtures.created()));
            var repo=t.context.getBean(PlatformAnalyticsRepository.class);
            var in=ReportFilter.parse("payments",null,null,"2026-12-09T12:00:00.123456789Z","2026-12-09T12:00:00.123456790Z","SUCCESS",null,50,null);
            assertEquals(1,((List<?>)repo.events(in).get("items")).size());assertEquals(1,((List<?>)repo.timeline(in).get("items")).size());
            var out=ReportFilter.parse("payments",null,null,null,"2026-12-09T12:00:00.123456789Z",null,null,50,null);assertTrue(((List<?>)repo.events(out).get("items")).isEmpty());
            var injection=ReportFilter.parse("catalog",null,null,null,null,null,"' OR 1=1 --",50,null);assertTrue(((List<?>)repo.events(injection).get("items")).isEmpty());
            assertEquals(1,((List<?>)repo.events(ReportFilter.parse("catalog",null,null,null,null,null,"Accessories",50,null)).get("items")).size());
            assertThrows(org.springframework.web.server.ResponseStatusException.class,()->ReportFilter.parse("payments",null,null,null,null,"FAILED",null,50,null));
        }
    }
    @Test void replayUsesSeparateMysqlDatabaseAndResumesWithoutDoubleCounting(){
        try(var source=new MySqlTestContext();var target=new MySqlTestContext()){
            source.service.process(EventFixtures.record(0,EventFixtures.created()));source.service.process(ProducerContractFixtures.paymentRecord(0,payment("PaymentCompleted")));
            long boundary=source.jdbc.queryForObject("SELECT max(id) FROM received_records",Long.class);
            var replay=new JournalRebuilder(source.jdbc,target.jdbc,target.service);var first=replay.rebuild(boundary,false);assertEquals(2,first.targetEvents());
            assertEquals(first,replay.rebuild(boundary,true));assertEquals(1,target.count("price_history"));
            assertThrows(IllegalArgumentException.class,()->replay.rebuild(boundary+1,true));
            assertThrows(IllegalStateException.class,()->new JournalRebuilder(source.jdbc,source.jdbc,source.service).rebuild(boundary,true));
        }
    }
    @Test void invalidRefundOrderAndOversizeAreDurableAndNotInventedAsSuccess(){
        try(var t=new MySqlTestContext()){
            t.service.process(ProducerContractFixtures.paymentRecord(0,payment("PaymentRefunded")));
            assertTrue(t.jdbc.queryForObject("SELECT quality_issues FROM payment_observations",String.class).contains("MISSING_COMPLETION"));
            assertEquals("REJECTED",t.service.process(ProducerContractFixtures.paymentRecord(1,"not-json")));
            assertEquals("REJECTED",t.service.process(ProducerContractFixtures.paymentRecord(2,"x".repeat(262145))));
            assertEquals(1,t.count("domain_events"));assertTrue(t.jdbc.queryForObject("SELECT raw_payload FROM received_records WHERE record_offset=2",String.class).contains("REDACTED"));
        }
    }
    @Test void runtimeCannotChangeSchemaButCanValidateAndProject(){
        try(var t=new MySqlTestContext()){
            new MySqlSchemaMigrator(t.jdbc).verify();
            assertThrows(org.springframework.dao.DataAccessException.class,()->t.jdbc.execute("CREATE TABLE forbidden_ddl(id INT)"));
            assertEquals("ACCEPTED",t.service.process(EventFixtures.record(0,EventFixtures.created())));
        }
    }
    @Test void migrationRefusesUnknownDatabaseAndChecksumDrift(){
        var unknown=new org.springframework.jdbc.core.JdbcTemplate(MySqlTestContext.source(MySqlTestContext.database()));
        unknown.execute("CREATE TABLE unrelated(id INT)");
        assertThrows(org.springframework.dao.DataAccessException.class,()->new MySqlSchemaMigrator(unknown).migrate());
        try(var t=new MySqlTestContext()){
            t.adminJdbc.update("UPDATE analytics_schema_history SET checksum=? WHERE version=1","0".repeat(64));
            assertThrows(IllegalStateException.class,()->new MySqlSchemaMigrator(t.jdbc).verify());
        }
    }
}
