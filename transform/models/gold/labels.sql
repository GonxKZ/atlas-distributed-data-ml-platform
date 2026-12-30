-- One row for each label that is closed. It closes 72 hours after the request, also for a parcel without any result: waiting
-- for the slow ones would leave out precisely the late parcels. Nothing that comes later changes it, neither a reading nor
-- another promise. Only a parcel that was known to be delivered, without knowing when, has none.
with first_request as (
  select parcel_id, decision, promised_at, requested_at + interval '72' hour as closed_at,
         row_number() over (partition by parcel_id order by requested_at, request_id) as n
  from {{ ref('prediction_requests') }}
), outcomes as (
  select asked.parcel_id, asked.decision, asked.closed_at,
         case when deliveries.known_at <= asked.closed_at then deliveries.delivered_at > asked.promised_at else true end as is_late
  from first_request as asked
  join {{ ref('deliveries') }} as deliveries on deliveries.parcel_id = asked.parcel_id
  where asked.n = 1 and asked.closed_at <= {{ until() }}
)
select parcel_id, is_late, cast({{ outcome_weight('decision') }} as double) as weight, closed_at
from outcomes
where is_late is not null
