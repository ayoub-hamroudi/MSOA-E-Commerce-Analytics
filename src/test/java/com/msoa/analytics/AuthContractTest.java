package com.msoa.analytics;

import com.msoa.analytics.auth.*;
import com.msoa.analytics.contract.EnvelopeReader;
import com.msoa.analytics.event.*;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.params.provider.MethodSource;
import tools.jackson.databind.json.JsonMapper;
import java.util.*;
import java.util.stream.Stream;
import static org.junit.jupiter.api.Assertions.*;

class AuthContractTest {
    final EnvelopeReader reader=new EnvelopeReader(new CatalogEventParser(new JsonMapper()));
    final AuthEventValidator validator=new AuthEventValidator(new JsonMapper());
    @ParameterizedTest @ValueSource(strings={"UserRegistered","LoginSucceeded","LoginFailed"})
    void acceptsThreeMinimalDevelopmentContracts(String type) {
        String key=type.equals("LoginFailed")?AuthFixtures.ATTEMPT:AuthFixtures.USER;
        var node=reader.read(AuthFixtures.event(type,EventFixtures.id()));
        var validated=validator.validate(reader.envelope(node,key),node);
        assertEquals(type,validated.event().eventType());assertEquals("auth-v1",validated.fingerprintVersion());
        assertEquals("auth-service",validated.envelope().source());assertNull(validated.event().data().before());
        for(String forbidden:List.of("password","email","token","secret","name","address"))
            assertFalse(validated.canonicalPayload().contains("\""+forbidden+"\""));
    }
    static Stream<String> sensitiveOrInvalidFields() {
        return Stream.of("password","password_hash","jwt","token","secret","email","username","login","name","requestBody");
    }
    @ParameterizedTest @MethodSource("sensitiveOrInvalidFields")
    void rejectsAnyAdditionalFieldAtRootDataOrAfter(String field) {
        String raw=AuthFixtures.event("UserRegistered",EventFixtures.id());var mapper=new JsonMapper();
        for(String location:List.of("root","data","after")) {
            @SuppressWarnings("unchecked") Map<String,Object> map=mapper.readValue(raw,Map.class);
            @SuppressWarnings("unchecked") Map<String,Object> data=(Map<String,Object>)map.get("data");
            @SuppressWarnings("unchecked") Map<String,Object> after=(Map<String,Object>)data.get("after");
            (location.equals("root")?map:location.equals("data")?data:after).put(field,"FORBIDDEN_TEST_MARKER");
            var node=reader.read(mapper.writeValueAsString(map));
            assertThrows(EventValidationException.class,()->validator.validate(reader.envelope(node,AuthFixtures.USER),node));
        }
    }
    @Test void refusesSnapshotsAndRegistrationFieldsThatDoNotMatchTheObservedOperation() {
        String raw=AuthFixtures.event("UserRegistered",EventFixtures.id());
        for(String altered:List.of(raw.replace("\"before\":null","\"before\":{}"),raw.replace("CUSTOMER","ADMIN"),
                raw.replace("\"role\":\"CUSTOMER\"","\"role\":7"),raw.replace("\"id\":\""+AuthFixtures.USER+"\"","\"id\":\""+AuthFixtures.ATTEMPT+"\""))) {
            var node=reader.read(altered);assertThrows(EventValidationException.class,()->validator.validate(reader.envelope(node,AuthFixtures.USER),node));
        }
    }
    @Test void failureCannotCarryAUserOrAccountExistenceReason() {
        String raw=AuthFixtures.event("LoginFailed",EventFixtures.id());
        for(String altered:List.of(raw.replace("AuthenticationAttempt","User"),raw.replace("INVALID_CREDENTIALS","USER_NOT_FOUND"),raw.replace("\"FAILED\"","\"SUCCEEDED\""))) {
            var node=reader.read(altered);assertThrows(EventValidationException.class,()->validator.validate(reader.envelope(node,AuthFixtures.ATTEMPT),node));
        }
    }
    @Test void rejectsNonUuidAggregateAndMismatchedSuccessOutcome() {
        var raw=AuthFixtures.event("LoginSucceeded",EventFixtures.id(),"not-a-user-id");var node=reader.read(raw);
        assertThrows(EventValidationException.class,()->validator.validate(reader.envelope(node,"not-a-user-id"),node));
        var failed=reader.read(AuthFixtures.event("LoginSucceeded",EventFixtures.id()).replace("SUCCEEDED","FAILED"));
        assertThrows(EventValidationException.class,()->validator.validate(reader.envelope(failed,AuthFixtures.USER),failed));
    }
}
