-- No key may be lost between bronze and silver, in either direction.
select coalesce(s.order_id, b.order_id) as order_id
from {{ ref('silver_orders') }} s
full outer join (select distinct order_id from {{ source('bronze', 'orders') }}) b
    using (order_id)
where s.order_id is null or b.order_id is null
