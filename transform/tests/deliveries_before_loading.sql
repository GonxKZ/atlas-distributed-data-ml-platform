{{ config(meta={'dimension': 'consistency', 'dataset': 'silver.deliveries'}) }}
select parcel_id from {{ ref('deliveries') }} where delivered_at < loaded_at
