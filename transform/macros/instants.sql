{# The midnight that closes the last day. No model asks the clock, so running a day again gives the same. #}
{% macro until() -%}
cast('{{ var("until", "2000-01-01 00:00:00+00:00") }}' as timestamp with time zone)
{%- endmacro %}

{# One row for each midnight after `first`, up to the one that closes the last day, in the column `event_at`. #}
{% macro midnights(first) -%}{{ return(adapter.dispatch('midnights')(first)) }}{%- endmacro %}

{% macro duckdb__midnights(first) -%}
select unnest(generate_series(date_trunc('day', {{ first }}) + interval '1' day, {{ until() }}, interval '1' day)) as event_at
{%- endmacro %}
