-- One row for each parcel that was loaded. `is_late` and `known_at` wait for the reading of its delivery.
with loaded as (
  select parcel_id, min(event_time) as loaded_at, min_by(hub_id, event_time) as hub_id, min_by(courier_id, event_time) as courier_id
  from {{ ref('parcel_scans') }}
  where event_type = 'loaded'
  group by parcel_id
), delivered as (
  select parcel_id, min(event_time) as delivered_at, min_by(kafka_time, event_time) as known_at
  from {{ ref('parcel_scans') }}
  where event_type = 'delivered'
  group by parcel_id
)
select loaded.parcel_id, loaded.hub_id, loaded.courier_id, orders.zone_id, loaded.loaded_at, orders.promised_at,
       delivered.delivered_at, delivered.delivered_at > orders.promised_at as is_late, delivered.known_at
from loaded
join {{ ref('orders') }} as orders on orders.parcel_id = loaded.parcel_id and orders.is_current
left join delivered on delivered.parcel_id = loaded.parcel_id
