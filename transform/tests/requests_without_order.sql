{{ config(severity='warn', meta={'dimension': 'completeness', 'dataset': 'gold.prediction_requests'}) }}
-- Loaded parcels that no model will learn from: their order was only known afterwards, or what is known of them is of no use.
select parcel_id from {{ ref('deliveries') }}
where parcel_id not in (select parcel_id from {{ ref('prediction_requests') }})
