-- One row for each request: the one that was answered or, if nobody asked, the one that would have been made when the
-- parcel was loaded, with the version of the order that was known then. Using a later one would be a small leak.
-- The service forgets an id after a week, so whoever repeats it later gets another answer. Only the first one counts.
with asked as (
  select request_id, parcel_id, hub_id, courier_id, zone_id, requested_at,
         cast(request_inputs['promised_at'] as timestamp with time zone) as promised_at,
         cast(request_inputs['distance_km'] as double) as distance_km,
         request_inputs['parcel_type'] as parcel_type, decision
  from {{ source('gold', 'predictions') }}
  where shadow_of is null and requested_at < {{ until() }}
  qualify row_number() over (partition by request_id order by requested_at, prediction_id) = 1
), known as (
  select deliveries.parcel_id, orders.hub_id, orders.courier_id, orders.zone_id, deliveries.loaded_at, orders.promised_at,
         orders.distance_km, orders.parcel_type,
         row_number() over (partition by deliveries.parcel_id order by orders.updated_at desc) as n
  from {{ ref('deliveries') }} as deliveries
  join {{ ref('orders') }} as orders on orders.parcel_id = deliveries.parcel_id and orders.updated_at <= deliveries.loaded_at
  where deliveries.parcel_id not in (select parcel_id from asked)
)
select request_id, parcel_id, hub_id, courier_id, zone_id, requested_at, promised_at, distance_km, parcel_type, decision
from asked
union all
select 'loading ' || parcel_id, parcel_id, hub_id, courier_id, zone_id, loaded_at, promised_at, distance_km, parcel_type, null
from known
where n = 1
