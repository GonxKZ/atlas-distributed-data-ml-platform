-- One row for each label that is closed. It closes 72 hours after the request, also for a parcel without any result: waiting
-- for the slow ones would leave out precisely the late parcels.
with first_request as (
  select parcel_id, decision, requested_at + interval '72' hour as closed_at,
         row_number() over (partition by parcel_id order by requested_at, request_id) as n
  from {{ ref('prediction_requests') }}
)
select asked.parcel_id,
       case when deliveries.known_at <= asked.closed_at then deliveries.is_late else true end as is_late,
       cast({{ outcome_weight('asked.decision') }} as double) as weight,
       asked.closed_at
from first_request as asked
join {{ ref('deliveries') }} as deliveries on deliveries.parcel_id = asked.parcel_id
where asked.n = 1 and asked.closed_at <= {{ until() }}
