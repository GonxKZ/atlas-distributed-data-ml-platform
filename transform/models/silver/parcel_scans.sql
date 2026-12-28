-- One row for each reading, whichever way it came. If it came more than once, the first time that somebody could read it.
with arrived as (
  select event_id, event_type, event_time, hub_id, scanner_id, courier_id, parcel_id, kafka_time, 'stream' as origin
  from {{ source('staging', 'parcel_scans') }}
  union all
  select event_id, event_type, event_time, hub_id, scanner_id, courier_id, parcel_id, kafka_time, 'late'
  from {{ source('silver', 'late') }}
  union all
  select scan_id, scan_type, scanned_at, depot_id, device_id, driver_id, package_id, uploaded_at, 'history'
  from {{ source('bronze', 'scan_history') }}
), numbered as (
  select *, row_number() over (partition by event_id order by kafka_time, origin desc) as n
  from arrived
  where kafka_time < {{ until() }}
)
select event_id, event_type, event_time, hub_id, scanner_id, courier_id, parcel_id, kafka_time, origin
from numbered
where n = 1
