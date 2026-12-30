-- One row for each version of an order. Queries use the current one; training, the one that was known at the time.
select parcel_id, hub_id, courier_id, zone_id, parcel_type, distance_km, promised_at, created_at, updated_at,
       row_number() over (partition by parcel_id order by updated_at desc) = 1 as is_current
from {{ source('bronze', 'orders') }}
where updated_at < {{ until() }}
