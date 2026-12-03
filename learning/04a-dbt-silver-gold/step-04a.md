# Step 04A: dbt only, from bronze to silver and gold

**Goal**: learn dbt alone: parse the raw bronze, remove duplicates, reason about time, and produce tables ready to query.

```
bronze (raw Parquet, frozen copy) ──► silver (parsed, typed, deduplicated) ──► gold (aggregates)
```

**Why a step with dbt only.** Step 04 was split in two (decision of 2026-11-20). Here there is no Docker, no
Redpanda, no producer or consumer: the input is a **frozen copy** of bronze Parquet files produced by the
`consumer.py` of step 03. One new concept at a time, and frozen data means that running a model twice gives
the same result, which makes dbt easier to debug. The full chain (local IaC + producer + consumer + dbt) is
step 04B.

## Theory (to expand)

- **dbt-duckdb sources on Parquet**: one glob reads every bronze file,
  `read_parquet('data/bronze/**/*.parquet', hive_partitioning = true)` (Q30 of step 03).
- **Parsing the raw payload**: bronze keeps the HSL message as text; silver opens it (`VP` -> `oper`, `veh`, `tst`, ...).
- **Typed contract** (dbt model contract) and an **error table** for payloads that cannot be parsed.
- **Deduplication** on the key `(oper, veh, tsi)`: every HSL event arrives 4 times (Q26 of step 03).
- **Event time vs processing time**: `tst` vs `received_at` (bronze is partitioned by `received_at`).
- **Late data**: a recompute window (lookback) for messages that arrive late.
- **Time windows**: aggregate per minute, per hour, per trip.
- **Incremental models**: process only the new data.
- **dbt tests**: key uniqueness, non-null values, plausible ranges.
- **Example gold tables**: average speed per line and hour, average delay per stop.

## Exercise

**Input data.** Copy some bronze Parquet files written by step 03 into this step's `data/bronze/`
(a copy, not a link: every step is self-contained). Include a few broken payloads on purpose, so the
error table has something to show.

_(the dbt exercises are to be defined when we get here)_

## Status

To do. Needs step 03 finished first (the bronze files come from its `consumer.py`).

## My notes

_(to fill in)_
