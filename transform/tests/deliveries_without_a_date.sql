{{ config(severity='warn', meta={'dimension': 'consistency', 'dataset': 'silver.deliveries'}) }}
-- Parcels whose delivery is dated before their loading, because some clock was wrong. If it was known on time, they have no label.
select parcel_id from {{ ref('deliveries') }} where known_at is not null and delivered_at is null
