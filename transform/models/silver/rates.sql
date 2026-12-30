-- One row for each price list and type of parcel. If a list was loaded again, the last one holds.
with numbered as (
  select *, row_number() over (partition by parcel_type, valid_from order by _loaded_at desc, _batch_id, _row desc) as n
  from {{ source('bronze', 'rates') }}
)
select parcel_type, valid_from, delivery_price, late_penalty, reassign_cost
from numbered
where n = 1
