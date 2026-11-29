{# Per-model high-water mark: the largest _batch_seq a model has consumed.
   A model reads only bronze batches above it. #}

{% macro cdc_create_watermark_table() %}
  create table if not exists {{ target.schema }}.cdc_watermark (
    model varchar primary key,
    batch_seq bigint
  )
{% endmacro %}

{% macro cdc_watermark(model_relation) %}
  coalesce(
    (select max(batch_seq) from {{ target.schema }}.cdc_watermark
     where model = '{{ model_relation.identifier }}'),
    0)
{% endmacro %}

{# Called as a post-hook: record the newest batch visible in `upstream`. #}
{% macro cdc_set_watermark(model_relation, upstream) %}
  insert or replace into {{ target.schema }}.cdc_watermark
  select '{{ model_relation.identifier }}',
         coalesce((select max(_batch_seq) from {{ upstream }}), 0)
{% endmacro %}
