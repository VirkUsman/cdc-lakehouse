-- Revenue and order counts in gold must equal a direct sum over silver.
with g as (
    select sum(revenue_cents) as revenue, sum(orders) as orders
    from {{ ref('gold_daily_revenue') }}
),
s as (
    select
        coalesce(sum(amount_cents) filter (
            where not _is_deleted and status in ('paid', 'shipped', 'delivered')), 0) as revenue,
        count(*) filter (where not _is_deleted) as orders
    from {{ ref('silver_orders') }}
)
select g.revenue, s.revenue as silver_revenue, g.orders, s.orders as silver_orders
from g, s
where g.revenue <> s.revenue or g.orders <> s.orders
