{# Lifetime orders and revenue per live customer, with their current tier. #}

select
    c.customer_id,
    c.name,
    c.country,
    c.tier,
    count(o.order_id) as orders,
    coalesce(sum(o.amount_cents) filter (
        where o.status in ('paid', 'shipped', 'delivered')
    ), 0) as revenue_cents
from {{ ref('silver_customers') }} c
left join {{ ref('silver_orders') }} o
    on o.customer_id = c.customer_id and not o._is_deleted
where not c._is_deleted
group by 1, 2, 3, 4
