{# Adds to each request the last state of its key that somebody could read at that moment, or nothing.

   A log only has states that replaced the previous one, so the last one available is also the newest that had happened.
   `requests` is the alias of the table of requests in the model that calls it. #}
{% macro point_in_time_join(states, alias, key, requests) -%}
{{ return(adapter.dispatch('point_in_time_join')(states, alias, key, requests)) }}
{%- endmacro %}

{% macro duckdb__point_in_time_join(states, alias, key, requests) -%}
asof left join {{ states }} as {{ alias }} on {{ alias }}.key = {{ requests }}.{{ key }} and {{ alias }}.available_at <= {{ requests }}.requested_at
{%- endmacro %}
