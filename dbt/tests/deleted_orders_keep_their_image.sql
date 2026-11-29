-- A tombstone is built from the before-image, so it must still know its date.
select order_id
from {{ ref('silver_orders') }}
where _is_deleted and order_date is null
