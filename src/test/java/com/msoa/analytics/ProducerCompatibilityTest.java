package com.msoa.analytics;
import com.msoa.analytics.auth.*;
import com.msoa.analytics.shipping.*;
import com.msoa.analytics.payments.*;
import com.msoa.analytics.event.*;
import com.msoa.analytics.contract.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import tools.jackson.databind.json.JsonMapper;
import static org.junit.jupiter.api.Assertions.*;

class ProducerCompatibilityTest {
    final JsonMapper json=new JsonMapper();final EnvelopeReader reader=new EnvelopeReader(new CatalogEventParser(json));
    @Test void actualAuthCreatedIsStrictAndHistoricalRegisteredCanonUnchanged(){
        var validator=new AuthEventValidator(json);var n=reader.read(ProducerContractFixtures.authCreated(EventFixtures.id()));
        var v=validator.validate(reader.envelope(n,AuthFixtures.USER),n);assertInstanceOf(AuthEvent.Created.class,v.event().data().after());
        assertEquals("auth-producer-v1",v.fingerprintVersion());assertTrue(v.canonicalPayload().contains("123456789"));
        var old=reader.read(AuthFixtures.event("UserRegistered",EventFixtures.id()));assertEquals("auth-v1",validator.validate(reader.envelope(old,AuthFixtures.USER),old).fingerprintVersion());
        for(String field:java.util.List.of("email","password","jwt")){
            var invalid=reader.read(OrderFixtures.mutate(json.writeValueAsString(n),"data.after."+field,"SYNTHETIC"));
            assertThrows(EventValidationException.class,()->validator.validate(reader.envelope(invalid,AuthFixtures.USER),invalid));
        }
    }
    @ParameterizedTest @ValueSource(strings={"ShipmentCreated","ShipmentUpdated"})
    void actualShippingHasNoInventedOriginAndRoundtrips(String type){
        var validator=new ShipmentEventValidator(json);var n=reader.read(ProducerContractFixtures.shipping(type,EventFixtures.id()));
        var v=validator.validate(reader.envelope(n,ShippingFixtures.SHIPMENT),n);assertNull(v.event().data().changeOrigin());
        assertFalse(v.canonicalPayload().contains("changeOrigin"));assertEquals("shipping-producer-v1",v.fingerprintVersion());
        var canonical=reader.read(v.canonicalPayload());assertEquals(v.event(),validator.validate(reader.envelope(canonical,ShippingFixtures.SHIPMENT),canonical).event());
    }
    @ParameterizedTest @ValueSource(strings={"PaymentCompleted","PaymentRefunded"})
    void realPaymentContractPreservesExactNumericValue(String type){
        var n=reader.read(ProducerContractFixtures.payment(type,EventFixtures.id(),"123456789012345678901234567890.1234567890123456789012345678901","2026-12-09T12:00:00.123456789Z"));
        var v=new PaymentEventValidator(json).validate(reader.envelope(n,OrderFixtures.ORDER),n);
        assertEquals("123456789012345678901234567890.1234567890123456789012345678901",v.event().data().after().amount().toPlainString());
        assertFalse(v.canonicalPayload().contains("before"));assertFalse(v.canonicalPayload().contains("currency"));
    }
    @Test void invalidPaymentDoesNotWeakenOtherEnvelopes(){
        String good=ProducerContractFixtures.payment("PaymentCompleted",EventFixtures.id(),"10","2026-12-09T12:00:00Z");
        for(String raw:java.util.List.of(OrderFixtures.mutate(good,"source","payment-service"),OrderFixtures.mutate(good,"data.after.status","FAILED"),OrderFixtures.mutate(good,"data.after.amount",-1),OrderFixtures.mutate(good,"data.after.currency","SYNTHETIC"),OrderFixtures.mutate(good,"data.before",null))){
            assertThrows(EventValidationException.class,()->{var n=reader.read(raw);new PaymentEventValidator(json).validate(reader.envelope(n,OrderFixtures.ORDER),n);});
        }
        String catalog=EventFixtures.created().replace("\"before\":null,","");var node=reader.read(catalog);
        assertThrows(EventValidationException.class,()->reader.envelope(node,"42"));
    }
}
