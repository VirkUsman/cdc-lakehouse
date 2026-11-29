# cdc-lakehouse

Change data capture on a laptop. Debezium-style insert, update and delete events (JSONL) are loaded into partitioned Parquet, then modelled with incremental dbt-duckdb models into a current-state silver layer and gold aggregates. Events arrive late and twice, and the models still end up in the right state.

```
events/<table>/*.jsonl            Debezium-style envelopes: op, ts_ms, source.lsn, before, after
        |  cdc_lakehouse.ingest   schema check, flatten, append
        v
bronze/<table>/event_date=YYYY-MM-DD/*.parquet     every event, typed columns + _op _lsn _ts_ms _batch_seq
        |  dbt (incremental, delete+insert)
        v
silver_orders, silver_customers   one row per key, latest LSN wins, deletes kept as tombstones
        |
        v
gold_daily_revenue (incremental), gold_customer_value (table)
```

## How it works

**Events.** `generator.py` writes deterministic streams: one directory per table, files of 100k lines. The same seed gives byte-identical files. A configurable fraction of events is delayed by up to 400 positions (so some land in a later file than events that followed them) and a fraction is delivered twice. The source LSN keeps the true order.

**Bronze.** One Parquet row per event, with the row image (`after`, or `before` for a delete) flattened into typed columns beside `_op`, `_lsn`, `_ts_ms` and `_batch_seq`. Partitioned by `event_date`. Append only. Readers use `union_by_name`, so files written before a column was added still read.

**Schema evolution.** Each table has a registry (`_meta/<table>.json`). Before a batch is written its column types are read from the raw JSON (`json_group_structure`, a full scan) and compared with the registry:

| Change in the batch | Result |
|---|---|
| new column | accepted, registry version bumped, history recorded |
| column missing from the whole batch | flagged, `SchemaViolation`, nothing written |
| type change (for example BIGINT to VARCHAR) | flagged, `SchemaViolation`, nothing written |
| integers arriving in a column registered as DOUBLE | accepted, every integer fits |
| column that is all null in the batch | skipped, no type information |

`--allow-breaking` writes the batch anyway and records the change. A drop accepted once is not reported again. dbt's `on_schema_change: append_new_columns` carries an added column into silver.

**Silver.** Latest event wins, where latest means highest `_lsn`, never arrival order. Each run reads only bronze batches above the model's watermark (`cdc_watermark` table, written by a post-hook), takes the newest event per key, and writes it only if its LSN beats the row already in silver. That makes a late older update, or a duplicate, a no-op. A delete is kept as a tombstone row (`_is_deleted`) built from the before-image, so a late update older than the delete cannot bring the row back.

**Gold.** `gold_daily_revenue` is incremental: only the dates of orders that changed since the last run are recomputed. A date and country whose orders were all deleted stays as a zero row, so incremental and full refresh produce the same table. `gold_customer_value` is a plain table.

**Data quality.** 20 dbt tests: unique and not null keys, accepted status and tier values, a relationship from orders to customers, and singular tests that silver carries the highest bronze LSN for every key, that no key is lost either way between bronze and silver, that gold revenue reconciles with silver, and that amounts are not negative.

## Run it

```bash
python3.11 -m venv .venv && . .venv/bin/activate
pip install -e ".[dev]"

cdc-lakehouse generate data --events 200000
cdc-lakehouse ingest data customers data/events/customers/batch-0001.jsonl
for f in data/events/orders/*.jsonl; do cdc-lakehouse ingest data orders "$f"; done
cdc-lakehouse dbt data build                  # run + test, incremental after the first time
cdc-lakehouse dbt data build --full-refresh
python -c "import duckdb; print(duckdb.connect('data/warehouse.duckdb').sql('select * from gold_daily_revenue order by 2, 3 limit 10'))"
```

Ingest exits with code 3 and writes nothing when the schema check fails.

Docker:

```bash
docker build -t cdc-lakehouse .
docker run --rm -v "$PWD/data:/lake" cdc-lakehouse generate /lake --events 20000
docker run --rm -v "$PWD/data:/lake" cdc-lakehouse ingest /lake orders /lake/events/orders/batch-0001.jsonl
```

## Tests

```bash
pytest -q          # 31 tests, about 14 s, includes real dbt runs
```

| File | What it proves |
|---|---|
| `test_generator.py` | same seed gives identical bytes; duplicate rate within tolerance of the config; delayed events present; envelope shape per op; evolution starts where asked |
| `test_schema.py` | each rule in the table above, in isolation |
| `test_ingest.py` | row counts equal line counts; each event sits in its own day's partition; deletes keep the before-image; batch sequence and registry persist; dropped column and type change write nothing; added column reads back null for old files; `--allow-breaking`; delete-only batch |
| `test_dbt_pipeline.py` | 40k generated events loaded one file per run give the same silver as a Python reference that applies events in LSN order, and the same silver and gold as one full load; a late older update loses, a duplicate changes nothing, a late update after a delete does not resurrect the row; an all-deleted group stays as a zero row; an added column flows to silver; a breaking change never reaches silver; a re-run with no new data changes nothing; and the dbt tests fail when silver is damaged (they do have teeth) |

## Measured results

Machine: Apple Silicon Mac, 10 cores, macOS, Python 3.11, DuckDB 2.0.1, dbt-core 1.12.7, dbt-duckdb 1.11.1. Single run each, generated data, seed 42, ingest in files of 100k lines.

```bash
python bench/bench.py --events 1000000     # results in bench/results/1m.json
python bench/bench.py --events 10000000 --out bench/results/10m.json
```

| | 1M events | 10M events |
|---|---|---|
| Events generated (lines incl. duplicates) | 1,000,000 (1,020,182) | 10,000,000 (10,199,842) |
| Generate | 6.5 s, 153k events/s | 70.1 s, 143k events/s |
| JSONL size | 352 MB | 3,565 MB |
| Bronze Parquet (zstd) | 15.6 MB | 168 MB |
| Ingest, first 90% in 100k-line batches | 945,923 lines in 1.75 s, **541k lines/s** | 10,157,618 lines in 19.5 s, **521k lines/s** |
| `dbt run`, initial build on first 90% | 0.46 s | 1.58 s |
| Last batch ingest | 74,259 lines, 0.17 s | 42,224 lines, 0.15 s |
| `dbt run`, incremental on that batch | **0.23 s** | **0.49 s** |
| `dbt run --full-refresh` on 100% | **0.28 s** | **1.10 s** |
| Incremental vs full refresh | 1.2x faster | 2.2x faster |
| `dbt test`, 20 data tests | 0.33 s | 0.52 s |
| Silver orders / customers rows | 318,196 / 6,961 | 3,184,694 / 69,973 |

After each run the incremental result was diffed against the full refresh with `EXCEPT` in both directions: 0 differing rows in all four models, at both sizes.

What the numbers say, plainly:

- Ingest is bound by two JSON passes (type detection, then the parse). The write is not the cost.
- At 1M events DuckDB rebuilds everything in about a quarter of a second, so the incremental model buys almost nothing there. The gap opens with volume: 2.2x at 10M, and the full-refresh cost grows with history while the incremental cost grows with the batch. The incremental path is worth having for its scaling, and the equality test is what makes it safe.
- dbt times are in-process (`dbtRunner`), with a warm manifest, and exclude Python start-up. A CLI call adds about a second.
- The "last batch" is the final file of the stream: 7.4% of the data at 1M events and 0.4% at 10M. The two columns are not the same experiment at two scales, and the 10M speedup is partly the smaller delta.
- "Events per second" in the ingest row counts lines, which include the redelivered duplicates. Generated events per second is the separate generate row.

## Trade-offs and limits

- **Order comes from one LSN.** The source LSN is treated as a total order per table. Events from several sources with independent logs would need a source id in the ordering key.
- **Ingest has no ledger.** Loading the same file twice writes its rows twice into bronze. Silver is unaffected, since duplicates lose on LSN, but bronze grows. A file manifest would close that.
- **Silver column types are not altered.** `append_new_columns` adds columns, it does not change types, which is why type changes are stopped at ingest and not let through.
- **Detection reads each batch twice.** A full scan with `json_group_structure` is exact but it is the larger half of ingest time. Sampling would be faster and could miss a column that appears late in a batch.
- **Dates stay strings in bronze.** `order_date` is VARCHAR because JSON has no date type and inference cannot know; gold casts it.
- **Soft deletes.** Tombstones stay in silver forever. Purging them is a policy decision (how late can an event be).
- **One writer.** DuckDB allows one writer process, so ingest and dbt run one after the other.

## License

MIT
