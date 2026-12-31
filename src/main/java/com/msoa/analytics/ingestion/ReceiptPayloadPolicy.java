package com.msoa.analytics.ingestion;

/** Privacy extension applied before writing a raw receipt, without changing deduplication. */
public interface ReceiptPayloadPolicy {
    String store(String topic,String raw,String status);
}
