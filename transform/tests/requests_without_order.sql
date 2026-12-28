{{ config(severity='warn', meta={'dimension': 'completeness', 'dataset': 'gold.prediction_requests'}) }}
-- Parcels that no model will learn from, because their order was only known after loading them. It counts them.
select parcel_id from {{ ref('deliveries') }}
where parcel_id not in (select parcel_id from {{ ref('prediction_requests') }})
