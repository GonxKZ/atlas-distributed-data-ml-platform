{# How many parcels an outcome stands for. It is `outcome_weight` of atlas/core/predictions.py, which explains why. #}
{% macro outcome_weight(decision) -%}
case {{ decision }} when 'reassign' then 0.0 when 'holdout' then 1.0 / {{ var('holdout_share', 0.1) }} else 1.0 end
{%- endmacro %}
