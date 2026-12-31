package com.msoa.analytics.contract;

/** An aggregate ID is meaningful only in its source and aggregate-type namespace. */
public record AggregateIdentity(String source, String aggregateType, String aggregateId) {}
