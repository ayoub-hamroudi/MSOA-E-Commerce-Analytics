package com.msoa.analytics;
import com.msoa.analytics.shipping.*;
import com.msoa.analytics.contract.EnvelopeReader;
import com.msoa.analytics.event.*;
import tools.jackson.databind.json.JsonMapper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;
class ShippingContractTest {
    final JsonMapper mapper=new JsonMapper();final EnvelopeReader reader=new EnvelopeReader(new CatalogEventParser(mapper));
    ShipmentEventValidator.ValidatedShipmentEvent validate(String raw){var n=reader.read(raw);return new ShipmentEventValidator(mapper).validate(reader.envelope(n,ShippingFixtures.SHIPMENT),n);}
    @ParameterizedTest @ValueSource(strings={"ShipmentCreated","ShipmentStatusChanged"})
    void serializesAndRevalidatesTwoMinimalContracts(String type){
        var v=validate(ShippingFixtures.event(type,EventFixtures.id()));assertEquals(v.event(),validate(v.canonicalPayload()).event());assertEquals("shipping-v1",v.fingerprintVersion());
        assertEquals(type.equals("ShipmentCreated"),v.event().data().before()==null);
    }
    static Stream<Arguments> invalid(){return Stream.of(Arguments.of("source","shipment-service"),Arguments.of("aggregateType","Order"),Arguments.of("aggregateId","1"),
        Arguments.of("data.after.id",EventFixtures.id()),Arguments.of("data.after.status","PAID"),Arguments.of("data.after.orderId"," "),Arguments.of("data.after.orderId",1),
        Arguments.of("data.after.createdAt","yesterday"),Arguments.of("data.after.updatedAt","2026-12-09"),Arguments.of("data.after.createdAt",null),
        Arguments.of("data.changeOrigin","UNKNOWN"),Arguments.of("data.before",Map.of()),Arguments.of("data.after",null),Arguments.of("schemaVersion",2));}
    @ParameterizedTest @MethodSource("invalid") void rejectsInvalidValues(String path,Object value){
        assertThrows(EventValidationException.class,()->validate(ShippingFixtures.mutate(ShippingFixtures.event("ShipmentCreated",EventFixtures.id()),path,value)));
    }
    @ParameterizedTest @ValueSource(strings={"address","recipientName","email","phone","jwt","credentials","bankAccount","secret","trackingNumber","requestBody"})
    void forbidsSensitiveAndUnneededFieldsAtEverySnapshotAndEnvelopeLevel(String field){
        for(String prefix:List.of("","data.","data.after."))assertThrows(EventValidationException.class,()->validate(ShippingFixtures.mutate(ShippingFixtures.event("ShipmentCreated",EventFixtures.id()),prefix+field,"FORBIDDEN_TEST_MARKER")));
        assertThrows(EventValidationException.class,()->validate(ShippingFixtures.mutate(ShippingFixtures.event("ShipmentStatusChanged",EventFixtures.id()),"data.before."+field,"FORBIDDEN_TEST_MARKER")));
    }
    @Test void onlyActualShippingTransitionsAreAcceptedAndSameStatusIsRejected(){
        Map<String,Set<String>> transitions=Map.of("PREPARING",Set.of("SHIPPED","CANCELLED"),"SHIPPED",Set.of("IN_TRANSIT"),"IN_TRANSIT",Set.of("DELIVERED"),"DELIVERED",Set.of(),"CANCELLED",Set.of());
        for(String from:transitions.keySet())for(String to:transitions.keySet()){
            String raw=ShippingFixtures.event("ShipmentStatusChanged",EventFixtures.id(),ShippingFixtures.SHIPMENT,ShippingFixtures.ORDER,from,to,"REST_STATUS","2026-12-09T12:01:00Z",ShippingFixtures.CREATED,"2026-12-09T12:01:00Z");
            if(transitions.get(from).contains(to))assertDoesNotThrow(()->validate(raw));else assertThrows(EventValidationException.class,()->validate(raw));
        }
    }
    @Test void acceptsBothDeclaredCreationOriginsWithoutPretendingToRunRabbit(){
        String raw=ShippingFixtures.event("ShipmentCreated",EventFixtures.id());assertDoesNotThrow(()->validate(ShippingFixtures.mutate(raw,"data.changeOrigin","RABBITMQ_PAYMENT")));
        assertThrows(EventValidationException.class,()->validate(ShippingFixtures.mutate(raw,"data.changeOrigin","REST_STATUS")));
        assertThrows(EventValidationException.class,()->validate(ShippingFixtures.mutate(raw,"data.after.status","DELIVERED")));
    }
    @Test void preservesOrderLinkAndCreationTimeWithinTransitionAndDoesNotInventOrderUuidConstraint(){
        String raw=ShippingFixtures.event("ShipmentStatusChanged",EventFixtures.id());assertEquals("legacy-order-42",validate(raw).event().data().after().orderId());
        assertThrows(EventValidationException.class,()->validate(ShippingFixtures.mutate(raw,"data.after.orderId","different-order")));
        assertThrows(EventValidationException.class,()->validate(ShippingFixtures.mutate(raw,"data.after.createdAt","2026-12-09T11:00:00Z")));
    }
}
