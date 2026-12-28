-- One row for each request with a closed label that counts, and what could be read of each view when it was made.
{% set views = {
  'courier_history_v1': ('courier_id', ['late_rate_28d']),
  'hub_activity_v1': ('hub_id', ['incidents', 'loaded']),
} %}
select requests.*, labels.is_late, labels.weight, labels.closed_at
  {%- for view, (key, features) in views.items() %},
  {{ view }}.event_at as {{ view }}__event_at, {{ view }}.available_at as {{ view }}__available_at
  {%- for feature in features %}, {{ view }}.{{ feature }} as {{ view }}__{{ feature }}{% endfor %}
  {%- endfor %}
from {{ ref('prediction_requests') }} as requests
join {{ ref('labels') }} as labels on labels.parcel_id = requests.parcel_id
{% for view, (key, _) in views.items() -%}
{{ point_in_time_join(ref(view ~ '_states'), view, key, 'requests') }}
{% endfor -%}
where labels.weight > 0
