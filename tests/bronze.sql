-- One delivered order, two payment attempts, one refund and a one-hour shift.
create table users as
select 'u' user_id, 'Porto' city, timestamp '2026-01-01' signup_at, 'active' account_status;

create table restaurants as
select 'r' restaurant_id, 'Kitchen' restaurant_name, 'Cafe' cuisine_type, 'Porto' city,
    'Main' street_address, 41 latitude, -8 longitude, 12 avg_prep_time_mins,
    true is_active, timestamp '2026-01-01' created_at;

create table couriers as
select 'c' courier_id, 'Test' full_name, '000' phone_number, 'Porto' city,
    'Bike' vehicle_type, timestamp '2026-01-01' created_at;

create table orders as
select 'o' order_id, 'u' user_id, 'r' restaurant_id, 'c' courier_id,
    ' save ' promo_code, 'Delivered' order_status, 41 delivery_latitude, -8 delivery_longitude,
    100 subtotal_amount, 5 delivery_fee, 10 discount_amount, 95 total_amount,
    timestamp '2026-10-01 10:00' placed_at, timestamp '2026-10-01 10:05' preparing_at,
    timestamp '2026-10-01 10:20' picked_up_at, timestamp '2026-10-01 10:40' delivered_at,
    null::timestamp cancelled_at, delivered_at updated_at;

create table order_items as
select 'i' order_item_id, 'o' order_id, 'Lunch' item_name, 'Meal' item_category,
    2 quantity, 50 unit_price, 100 line_total, timestamp '2026-10-01 10:00' created_at;

create table payments as
select payment_id, 'o' order_id, 'card' payment_method, payment_status, 'EUR' currency,
    95 amount, payment_id provider_txn_ref, timestamp '2026-10-01 10:00' created_at,
    created_at updated_at
from (values ('p1','failed'), ('p2','succeeded')) t(payment_id,payment_status);

create table support_refunds_disputes as
select 't' ticket_id, 'o' order_id, 'Late' reason, '2.00' refund_amount, 'Approved' status,
    '2026-10-01 12:00:00+00' created_at;

create table restaurant_commission_contracts as
select 'k' contract_id, 'r' restaurant_id, 'Kitchen' restaurant_name,
    '20' commission_pct, '0' onboarding_fee, '2026-01-01' effective_from,
    '2026-12-31' effective_to;

create table marketing_campaign_promos as
select 'm' campaign_promo_id, 'Lunch' campaign_name, 'SAVE' promo_code,
    'percentage' discount_type, '10' discount_value, '50' min_order_subtotal,
    '2026-10-01' start_date, '2026-10-31' end_date, 'Porto' target_city;

create table courier_shifts_incentives as
select 's' shift_id, 'c' courier_id, 'Porto' city, 'bike' vehicle_type,
    '2026-10-01 10:00:00+00' shift_start_ts, '2026-10-01 11:00:00+00' shift_end_ts,
    '8' base_hourly_rate, '0' peak_bonus_per_order;

create table app_events as
select i::varchar event_id, 'session' session_id, 'u' user_id, 'r' restaurant_id,
    case when i = 5 then 'o' end order_id, event_name,
    timestamp '2026-10-01 09:55' + i * interval '1 minute' event_timestamp,
    '{}' event_properties, 'SAVE' promo_code, 'Porto' city, 'Android' device_platform,
    '1' app_version, 'events.parquet' source_file
from unnest(['app_opened','restaurant_viewed','item_added','checkout_started','order_placed'])
with ordinality t(event_name,i);

-- The duplicate arrives later and should not affect reception latency.
create table driver_gps_pings as
select 'ping' ping_id, 'c' courier_id, 'o' order_id,
    timestamp '2026-10-01 10:40' ping_timestamp, 41 latitude, -8 longitude,
    0 speed_kmh, 360 heading_deg, 1 accuracy_m, 'Delivered' courier_status,
    80 battery_pct, 'gps.parquet' source_file,
    ping_timestamp + delay_seconds * interval '1 second' received_at
from (values (2), (7)) t(delay_seconds);

insert into marketing_campaign_promos
select * replace ('expired' as campaign_promo_id, '2025-10-01' as start_date, '2025-10-31' as end_date)
from marketing_campaign_promos;

insert into app_events
select * replace ('abandoned' as session_id, 'extra' as event_id)
from app_events where event_name = 'app_opened';

update restaurant_commission_contracts set effective_to = '';
