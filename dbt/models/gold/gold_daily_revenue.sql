{{ config(
    materialized='incremental',
    unique_key='day_country',
    incremental_strategy='delete+insert',
    post_hook="{{ cdc_set_watermark(this, ref('silver_orders')) }}"
) }}

{#
  Orders and revenue per order_date and country. Incremental: only the dates of
  orders that changed since the last run are recomputed. A group whose orders
  were all deleted stays as a zero row, so a full refresh gives the same table.
#}

with affected as (
    select distinct order_date from {{ ref('silver_orders') }}
    {% if is_incremental() %}
    where _batch_seq > {{ cdc_watermark(this) }}
    {% endif %}
)

select
    o.order_date || '|' || o.country as day_country,
    cast(o.order_date as date) as order_date,
    o.country,
    count(*) filter (where not o._is_deleted) as orders,
    count(*) filter (where not o._is_deleted and o.status = 'cancelled') as cancelled_orders,
    coalesce(sum(o.amount_cents) filter (
        where not o._is_deleted and o.status in ('paid', 'shipped', 'delivered')
    ), 0) as revenue_cents
from {{ ref('silver_orders') }} o
join affected a on a.order_date = o.order_date
group by 1, 2, 3
