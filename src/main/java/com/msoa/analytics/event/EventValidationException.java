package com.msoa.analytics.event;

public class EventValidationException extends RuntimeException {
    private final String reason;
    public EventValidationException(String reason) {
        super(reason);
        this.reason = reason;
    }
    public String reason() { return reason; }
}
