-- Every silver row must carry the highest LSN bronze holds for its key,
-- whatever order the events arrived in.
select s.order_id, s._lsn, b.max_lsn
from {{ ref('silver_orders') }} s
join (
    select order_id, max(_lsn) as max_lsn
    from {{ source('bronze', 'orders') }}
    group by 1
) b using (order_id)
where s._lsn <> b.max_lsn
