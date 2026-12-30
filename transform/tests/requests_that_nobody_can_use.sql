{{ config(severity='warn', meta={'dimension': 'validity', 'dataset': 'gold.prediction_requests'}) }}
-- Requests that were answered and are out of the contract, so no model will learn from them. The ones without decision were not asked.
select distinct request_id from {{ source('gold', 'predictions') }}
where shadow_of is null and requested_at < {{ until() }}
  and request_id not in (select request_id from {{ ref('prediction_requests') }} where decision is not null)
