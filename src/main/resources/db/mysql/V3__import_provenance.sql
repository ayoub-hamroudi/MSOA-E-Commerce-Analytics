-- Migration provenance, not a second event journal. The original ledger stays archived verbatim.
CREATE TABLE analytics_import_history (
 source_fingerprint CHAR(64) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
 logical_digest CHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
 source_schema_history LONGTEXT NOT NULL,
 source_counts LONGTEXT NOT NULL,
 source_coordinates LONGTEXT NOT NULL,
 imported_at VARCHAR(40) CHARACTER SET ascii COLLATE ascii_bin NOT NULL
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;
