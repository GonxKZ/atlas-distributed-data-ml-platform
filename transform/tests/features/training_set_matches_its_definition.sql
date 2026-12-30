{{ config(meta={'dimension': 'consistency', 'dataset': 'gold.training_set'}) }}
-- The fast join gives the same as the definition: among what could be read, the state that happened last.
with literal as (
  select requests.request_id, max_by(states.incidents, row(states.event_at, states.revision)) as incidents
  from {{ ref('training_set') }} as requests
  join {{ ref('hub_activity_v1_states') }} as states on states.key = requests.hub_id and states.available_at <= requests.requested_at
  group by requests.request_id
)
select requests.request_id
from {{ ref('training_set') }} as requests
left join literal on literal.request_id = requests.request_id
where requests.hub_activity_v1__incidents is distinct from literal.incidents
