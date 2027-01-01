-- A customer can browse before placing an order, so we expect gaps in order_id.
{{ profile_source(source('s3_telemetry', 'app_events')) }}
