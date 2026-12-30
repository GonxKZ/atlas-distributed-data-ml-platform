-- One row for each parcel that was loaded. Of several readings of the same thing counts the one that arrived first: another
-- one can come when the label is closed, and would change it. `is_late` and `known_at` wait for the reading of the delivery.
-- If it is dated before the loading, some clock was wrong: it is known that the parcel was delivered, and not when.
with numbered as (
  select parcel_id, event_type, event_time, hub_id, courier_id, kafka_time,
         row_number() over (partition by parcel_id, event_type order by kafka_time, event_time, event_id) as n
  from {{ ref('parcel_scans') }}
  where event_type in ('loaded', 'delivered')
), loaded as (
  select parcel_id, hub_id, courier_id, event_time as loaded_at from numbered where event_type = 'loaded' and n = 1
), delivered as (
  select loaded.parcel_id, case when numbered.event_time >= loaded.loaded_at then numbered.event_time end as delivered_at,
         numbered.kafka_time as known_at
  from numbered
  join loaded on loaded.parcel_id = numbered.parcel_id
  where numbered.event_type = 'delivered' and numbered.n = 1
)
select loaded.parcel_id, loaded.hub_id, loaded.courier_id, orders.zone_id, loaded.loaded_at, orders.promised_at,
       delivered.delivered_at, delivered.delivered_at > orders.promised_at as is_late, delivered.known_at
from loaded
join {{ ref('orders') }} as orders on orders.parcel_id = loaded.parcel_id and orders.is_current
left join delivered on delivered.parcel_id = loaded.parcel_id
