{{ config(meta={'dimension': 'integrity', 'dataset': 'silver.deliveries'}) }}
-- A reading can arrive before its order, but not one in two hundred: that is an extraction that has stopped.
with loaded as (
  select distinct parcel_id from {{ ref('parcel_scans') }} where event_type = 'loaded'
), missing as (
  select count(*) as missing from loaded where parcel_id not in (select parcel_id from {{ ref('deliveries') }})
)
select missing from missing where missing > 0.005 * (select count(*) from loaded)
