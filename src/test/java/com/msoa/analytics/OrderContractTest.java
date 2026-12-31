package com.msoa.analytics;
import com.msoa.analytics.orders.*;
import com.msoa.analytics.contract.EnvelopeReader;
import com.msoa.analytics.event.*;
import tools.jackson.databind.json.JsonMapper;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.*;
import org.junit.jupiter.api.Test;
import java.util.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;
class OrderContractTest {
    final JsonMapper mapper=new JsonMapper();final EnvelopeReader reader=new EnvelopeReader(new CatalogEventParser(mapper));
    OrderEventValidator.ValidatedOrderEvent validate(String raw) {var n=reader.read(raw);return new OrderEventValidator(mapper).validate(reader.envelope(n,OrderFixtures.ORDER),n);}
    @ParameterizedTest @ValueSource(strings={"OrderCreated","OrderCancelled","OrderStatusChanged"})
    void acceptsAndSerializesMinimalContracts(String type) {
        var v=validate(OrderFixtures.event(type,EventFixtures.id()));var round=validate(v.canonicalPayload());
        assertEquals(v.event(),round.event());assertEquals("orders-v1",v.fingerprintVersion());
        assertEquals(type.equals("OrderCreated"),v.event().data().before()==null);
    }
    static Stream<Arguments> invalid() {return Stream.of(
        Arguments.of("source","order-service"),Arguments.of("aggregateType","User"),Arguments.of("aggregateId","123"),
        Arguments.of("data.after.id",EventFixtures.id()),Arguments.of("data.after.status","REFUNDED"),
        Arguments.of("data.after.total",-1),Arguments.of("data.after.total","120.5"),Arguments.of("data.after.total",null),
        Arguments.of("data.after.standalone","true"),Arguments.of("data.changeOrigin","UNKNOWN"),
        Arguments.of("data.before",Map.of()),Arguments.of("data.after",null));}
    @ParameterizedTest @MethodSource("invalid") void rejectsInvalidValues(String path,Object value) {
        assertThrows(EventValidationException.class,()->validate(OrderFixtures.mutate(OrderFixtures.event("OrderCreated",EventFixtures.id()),path,value)));
    }
    @ParameterizedTest @ValueSource(strings={"email","address","customer","userId","jwt","password"})
    void rejectsSensitiveOrUnneededFieldsAtAllLevels(String field) {
        for(String prefix:List.of("","data.","data.after."))assertThrows(EventValidationException.class,
            ()->validate(OrderFixtures.mutate(OrderFixtures.event("OrderCreated",EventFixtures.id()),prefix+field,"FORBIDDEN_TEST_MARKER")));
        assertThrows(EventValidationException.class,()->validate(OrderFixtures.mutate(OrderFixtures.event("OrderCancelled",EventFixtures.id()),"data.before."+field,"FORBIDDEN_TEST_MARKER")));
    }
    @Test void cancellationHasExactlyOneEventTypeRegardlessOfRoute() {
        String cancel=OrderFixtures.event("OrderCancelled",EventFixtures.id());
        assertDoesNotThrow(()->validate(OrderFixtures.mutate(cancel,"data.changeOrigin","STATUS_PATCH")));
        assertThrows(EventValidationException.class,()->validate(OrderFixtures.mutate(cancel,"eventType","OrderStatusChanged")));
        assertThrows(EventValidationException.class,()->validate(OrderFixtures.mutate(cancel,"data.after.status","PAID")));
    }
    @Test void refusesNoOpBackwardTransitionsAndMutationOfImmutableValues() {
        String change=OrderFixtures.event("OrderStatusChanged",EventFixtures.id());
        for(String status:List.of("PENDING_PAYMENT","DELIVERED","CANCELLED"))assertThrows(EventValidationException.class,()->validate(OrderFixtures.mutate(change,"data.after.status",status)));
        assertThrows(EventValidationException.class,()->validate(OrderFixtures.mutate(change,"data.after.total",99)));
        assertThrows(EventValidationException.class,()->validate(OrderFixtures.mutate(change,"data.after.standalone",false)));
        assertThrows(EventValidationException.class,()->validate(OrderFixtures.mutate(change,"data.before.status","DELIVERED")));
    }
}
