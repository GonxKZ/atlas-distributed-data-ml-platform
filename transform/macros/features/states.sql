{# Every state of a view that somebody could read: what the log says and, before its first stamp, the estimate. #}
{% macro states(view, features) -%}
{%- set columns = ['key', 'event_at', 'revision', 'available_at'] + features -%}
{%- set log = source('features', view ~ '_log') -%}
select {{ columns | join(', ') }} from {{ source('features', view ~ '_history') }}
where available_at < coalesce((select min(available_at) from {{ log }}), {{ until() }})
union all
select {{ columns | join(', ') }} from {{ log }}
where available_at < {{ until() }}
{%- endmacro %}
