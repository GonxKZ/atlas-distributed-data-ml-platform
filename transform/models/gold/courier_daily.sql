-- One row for each courier and each midnight since the first label closed, with the labels of the 28 days before it. The
-- rate of somebody with few deliveries is pulled towards the general one, as if there were 20 more parcels with it.
with outcomes as (
  select deliveries.courier_id, labels.closed_at, labels.weight, case when labels.is_late then labels.weight else 0.0 end as late
  from {{ ref('labels') }} as labels
  join {{ ref('deliveries') }} as deliveries on deliveries.parcel_id = labels.parcel_id
), days as (
  {{ midnights('(select min(closed_at) from ' ~ ref('labels') ~ ')') }}
), recent as (
  select days.event_at, outcomes.courier_id, sum(outcomes.weight) as weight, sum(outcomes.late) as late,
         sum(case when outcomes.weight > 0 then 1 else 0 end) as deliveries
  from days
  join outcomes on outcomes.closed_at < days.event_at and outcomes.closed_at >= days.event_at - interval '28' day
  group by days.event_at, outcomes.courier_id
), general as (
  select event_at, sum(late) / nullif(sum(weight), 0) as rate from recent group by event_at
), couriers as (
  select distinct courier_id from {{ ref('orders') }}
)
select couriers.courier_id, days.event_at,
       (coalesce(recent.late, 0) + 20 * general.rate) / (coalesce(recent.weight, 0) + 20) as late_rate_28d,
       cast(coalesce(recent.deliveries, 0) as bigint) as deliveries_28d
from days
cross join couriers
left join general on general.event_at = days.event_at
left join recent on recent.event_at = days.event_at and recent.courier_id = couriers.courier_id
