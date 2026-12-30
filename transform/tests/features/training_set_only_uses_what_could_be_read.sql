{{ config(meta={'dimension': 'consistency', 'dataset': 'gold.training_set'}) }}
select request_id from {{ ref('training_set') }}
where hub_activity_v1__available_at > requested_at or courier_history_v1__available_at > requested_at
