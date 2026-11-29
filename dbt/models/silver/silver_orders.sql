{{ config(
    unique_key='order_id',
    post_hook="{{ cdc_set_watermark(this, source('bronze', 'orders')) }}"
) }}

{#
  Current state of each order, latest event wins.
  "Latest" means highest source LSN, not arrival order and not file order, so
  late events and duplicates cannot overwrite newer state. A delete keeps a
  tombstone row (_is_deleted) with its LSN, so a late-arriving older update
  cannot bring the row back.
#}

with new_events as (
    select * from {{ source('bronze', 'orders') }}
    {% if is_incremental() %}
    where _batch_seq > {{ cdc_watermark(this) }}
    {% endif %}
),

winners as (
    select * from new_events
    qualify row_number() over (
        partition by order_id order by _lsn desc, _ts_ms desc
    ) = 1
)

select
    w.* exclude (_op, event_date),
    w._op = 'd' as _is_deleted
from winners w
{% if is_incremental() %}
left join {{ this }} t on t.order_id = w.order_id
where t.order_id is null or w._lsn > t._lsn
{% endif %}
