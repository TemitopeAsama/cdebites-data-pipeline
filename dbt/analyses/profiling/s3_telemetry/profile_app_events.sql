-- Inspect event fields for sparse attributes and use approximate cardinality to spot
-- likely identifiers.
{{ profile_source(source('s3_telemetry', 'app_events')) }}
