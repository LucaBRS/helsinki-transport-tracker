# PROGRESS

Last updated: 2026-12-10.

## Where we are

Branch `wim` (write-it-myself), started 2026-12-04. All AI-written code was removed (commit cd5755f); the full
reference version lives on branch `learning_steps` (read it with `git show learning_steps:<path>`).
Luca rewrites every component himself, following the ladder in `CLAUDE.md`; Claude teaches and reviews only.
Everything below "Steps" describes the `learning_steps` version: it is the design to rebuild, not code on this branch.
Next concrete step: finish the open review points of the explore script (no rewrite from scratch: Luca's decision,
2026-12-10, the 3 SOLUZIONE fixes were explained: leading `/` = empty first topic level, `on_connect` parameters). The file is now `explore-hsl.py` (still a hyphen: not importable, use `explore_hsl.py`).
Still open from the review: reason code check before subscribe, unused constants and `ENDPOINT`, lying comments,
replace the `print(client)` / `print(userdata)` lines with `dir(msg)`, then decode the payload (bytes -> JSON -> dict).
Learned 2026-12-09: topic levels in a real message; `tst` = vehicle time ISO 8601 UTC with ms, `tsi` = same instant
as Unix seconds. Open question for Luca: which fields identify "the same event" repeated (the 4 copies)?

## Ladder (branch `wim`)

| Component | Rung reached | Code |
|---|---|---|
| `explore_hsl.py` | 4 in progress (Luca chose the empty file directly) | written by Luca, except 3 bug fixes given by Claude (SOLUZIONE 2026-12-09); Luca decided 2026-12-10 NOT to rewrite the file, the fixes were explained instead: leading `/` in the topic, `on_connect` 5 parameters, `tram` level in the topic list. **Works** 2026-12-09: tram messages received |
| `producer.py` | 0 | - |
| `parse_message` | 0 | - |
| `file_name` | 0 | - |
| `group_by_partition` | 0 | - |
| `finish_batch` | 0 | - |
| full consumer loop | 0 | - |
| step 04A dbt models | 0 | - |

Rungs: 1 explain, 2 fill the gaps, 3 comments first, 4 empty file, 5 variant. Tests in `tests/` (none yet).
Not in the component list yet: `docker-compose.yml` (also removed in cd5755f): to decide whether Luca rewrites it or restores it.

## Steps

| Step | Folder | Status |
|---|---|---|
| 01 MQTT connection | `learning/01-mqtt-connessione/` | done (explore_hsl.py, explore_two_routes.py, notes and questions) |
| 02 Parquet micro-batch | `learning/02-parquet-microbatch/` | done; typed bronze **kept on purpose** as a learning exercise (note at the top of `step-02.md`); exercises 4-7 deferred |
| 03 Redpanda / Kafka | `learning/03-redpanda-kafka/` | producer works; `consumer_1_just_read_first_10.py` works; `consumer_2_just_test_broken_msg.py` works; `consumer_3_just_poll_and_buffer.py` works (part 3) |
| 04A dbt only | `learning/04a-dbt-silver-gold/` | not started; dbt on a frozen copy of step 03 bronze |
| 04B chain + local IaC | `learning/04b-pipeline-iac/` | not started; rebuild from scratch, IaC first, run by hand |
| 05 Orchestration | `learning/05-orchestrazione/` | not started (stub); Dagster vs Airflow undecided |
| 06 Fabric | `learning/06-fabric/` | not started (stub) |

## What exists in step 03

- `docker-compose.yml`: Redpanda (`redpanda-0`, external address `localhost:19092`) + console (`http://localhost:8080`), volume `redpanda-0` keeps the log.
- Topic `hsl.tram.positions` (1 partition, 7 days). On 2026-12-03 LOG-START-OFFSET = 8193: retention removed the November messages (905-8192),
  never written to bronze, so lost for good (live proof of the raw bronze decision).
- Topic `hsl.tram.positions.dead` (1 partition, 30 days), created by hand.
- `producer.py`: MQTT -> envelope `{"mqtt_topic", "received_at", "payload"}`, key = `operator/vehicle`,
  async `produce()`, `poll()` loop with counters, `flush(10)` at exit. Tested on the real setup: works.
- `consumer_1_just_read_first_10.py` (renamed from `consumer_read.py`): reads N messages with group `debug-reader`,
  never commits, prints `tsi` and `mqtt_topic`. Works.
- `consumer_2_just_test_broken_msg.py` (was `consumer.py` after parts 1-2, renamed 2026-11-19): topic check +
  raw bronze `parse_message` on 6 hand-made examples. Tested by Luca: 3x bad envelope, 1x schema mismatch,
  non-JSON payload kept, good payload kept. Kept as a test bench.
- `consumer_3_just_poll_and_buffer.py` (part 3, 2026-11-19): subscribe, `poll(1.0)`, parse, buffer, batch due at
  500 rows / 60 s (only printed), WARNING on an empty window. No write, no DLQ, no commit; own group `debug-poll-buffer`.
  Tested by Luca 2026-11-19 (producer off): offsets 905-8192 = 14 batches of 500 + 1 of 288, 0 broken, then WARNING.
  One batch spanned 2026-11-18 14:33 and 2026-11-19 16:17 (two producer runs) -> part 4 must split a batch by partition folder.
- `consumer_4_just_write_and_commit.py` (part 4, 2026-11-20): write Parquet (atomic, one file per date/hour of
  `received_at`) -> flush dead letters (original bytes + headers reason/source_*) -> sync commit. Stops without
  committing on any failure. Own group `debug-write-commit`, own folder `data/bronze_part4/`.
  First run by Luca 2026-12-03: batches of 500 written to `date=2026-12-03/hour=16/`, file names contiguous
  (8693-9192, 9193-9692, ... 10693-11192), committed. Re-run: restarted from the bookmark (not from the oldest message), WARNING after 60 s.
  `rpk group describe debug-write-commit`: CURRENT-OFFSET 11542 = LOG-END-OFFSET 11542, LAG 0, STATE Empty (no members, bookmark kept).
- `consumer_5_just_clean_shutdown.py` (part 5, 2026-12-03): clean Ctrl+C (`close_shift`: last batch written, flushed,
  committed; second Ctrl+C = stop, no commit) + explicit commit of the last HANDLED offset (`TopicPartition`, offset + 1).
  Group `debug-clean-shutdown`, folder `data/bronze_part5/`. Tested by Luca 2026-12-03: Ctrl+C before the WARNING wrote the 349 rows in memory and committed;
  re-run + Ctrl+C -> "nothing to write". Broken-message test (2026-12-03): `echo "questo non e JSON" | rpk topic produce`
  -> offset 11542 "bad envelope -> dead letter", after 60 s "0 rows in 0 file(s), 1 dead letter(s), committed up to offset 11543".
  `rpk topic consume hsl.tram.positions.dead -o -1 -n 1` shows the message. Broken-message test done.
- Logging (Q32): on branch `wim` Luca uses the `logging` module from step 01 on (decided 2026-12-10, replaces "print() until 04B");
  structured logs (JSON) and alerts still in step 05.
- Consumers 2-5 mark new code with `NEW in part N` / `CHANGED in part N`; progression table in `step-03.md`.
  Broken-message and bookmark commands in `step-03-commands.md` section 8.
- `consumer_6_just_crash_after_write.py` (2026-12-03, failure test b): `consumer.py` + `--crash` = `os._exit(1)` right after the
  first write, before flush and commit. Group `debug-crash`, folder `data/bronze_part6/`. Syntax checked only, NOT run yet.
- `consumer.py` (2026-12-03): the complete consumer = `consumer_5` without markers, group `parquet-writer`, folder `data/bronze/`.
  Run by Luca 2026-12-03: works, broken message 11542 handled again (a new group re-reads it, so `.dead` now holds a 2nd copy).
  `rpk group describe parquet-writer`: CURRENT-OFFSET 11543 = LOG-END-OFFSET 11543, LAG 0, LOG-START 8193. Consumer done.
  Failure test a (2026-12-03): consumer off + producer on -> LAG grew (2466 after ~45 s, CURRENT-OFFSET fixed at 11543);
  consumer on -> fast catch-up in batches of 500, then LAG oscillates 0-500 (commit once per batch, ~9 s at 55 msg/s). The snapshots `consumer_N_just_*.py` stay (N = order of creation).
- `step-03.md`, `step-03-questions.md` (Q1-Q32), `step-03-commands.md`, `threads.png` (three-thread diagram).
- `messages.json`: export from the Redpanda console of 4 records of `__consumer_offsets`
  (group `debug-reader` joining/leaving, no commits). Committed in git; keep or delete: to decide.

## Design agreed for `consumer.py`

- **Raw bronze.** The HSL payload is never opened in the consumer. Bronze contract (`BRONZE_SCHEMA`):
  `received_at`, `mqtt_topic`, `kafka_key`, `kafka_partition`, `kafka_offset`, `payload` (text, untouched).
- Two checks per message: 1) envelope readable (JSON, keys present, `received_at` valid) -> else `"bad envelope"`;
  2) the row respects `BRONZE_SCHEMA`, checked one message at a time -> else `"schema mismatch"`.
  Broken messages -> `hsl.tram.positions.dead` with the reason; the offset moves on.
- One thread, one loop: `poll(1.0)` -> `parse_message` -> buffer. No lock needed.
- Buffer due at 500 messages or 60 s (also checked when `poll` returns `None`, timer with `time.monotonic()`).
- Empty window (60 s with no messages): **no empty Parquet file**, print a warning line instead (standard split:
  the consumer only REPORTS silence; deciding if it is a problem is a freshness alert in step 05, which knows the tram hours; consumer lag is a separate alert).
- Order on every batch: **1) write Parquet (atomic, .tmp then rename), 2) `flush()` the dead letter
  producer, 3) `consumer.commit(asynchronous=False)`**.
- Settings: `group.id = "parquet-writer"`, `enable.auto.commit = False`, `auto.offset.reset = "earliest"`.
- Output folder computed from the location of `consumer.py` (not the current directory).
- No import from step 02: pieces are copied and adapted (each step is self-contained).
- The script only CHECKS that both topics exist; creating them is setup (`step-03-commands.md`, section 2).
- Ctrl+C: write the remaining buffer, flush, commit, `close()`.
- Built in 5 parts: 1) config + topic check (done), 2) parse (written), 3) poll loop + buffer,
  4) write -> flush -> commit, 5) Ctrl+C + manual broken-message test. Tests: one command at a time, failure first.

## Decisions (and why)

- Redpanda between MQTT and files: if the writer stops, messages wait in the log. Producer stays tiny and "dumb".
- At-least-once (write, then commit): lost data cannot be recovered, duplicates can be removed in silver.
- **Bronze is raw** (2026-11-18): Redpanda keeps 7 days, after that bronze is the only copy, so it keeps
  everything. Bronze only rejects what it cannot store (broken envelope); it never judges the content.
  Parsing, the full typed contract (oper, veh, tst, ...; dbt model contract) and an error table go to silver.
- **Bronze partitioned by `received_at`** (arrival time, UTC) `date=YYYY-MM-DD/hour=HH`, because the payload
  is not opened. Event time (`tst`) and late data are handled in silver. (Replaces "partitioned by event time".)
- Schemas are always declared by hand (never inferred): small one in bronze, full one in silver.
- Partition key = `operator/vehicle` so each tram's events stay in order.
- Port 1883 without TLS for the HSL broker (8883 certificate error on this PC).
- **4 copies of every event: confirmed real duplicates from HSL** (same MQTT topic, same `tsi`, interleaved
  with other trams; Q26). Cause on the HSL side unknown, outside our code. Bronze keeps them, silver dedups on `(oper, veh, tsi)`.
- DLQ topic retention 30 days (dead letters are evidence and may be noticed late).
- **Step 04 split in 04A + 04B** (2026-11-20): one new concept at a time (dbt alone on frozen data, then the chain
  with IaC). Progression: by hand (03) -> dbt alone (04A) -> chain + IaC, run by hand (04B) -> automated (05).
- Bronze in step 03 = plain Hive-partitioned Parquet (base of a data lake, read by dbt-duckdb with one glob).
  Known limits: small files (compaction in step 05) and no table format; in Fabric/Databricks bronze becomes Delta (Q30).
- Bronze file name = Kafka offsets `p0-o000000000905-o000000001404.parquet`, 12 digits (traceability; overlapping names show duplicates).

## Open problems

- **Topic auto-creation is on** (`--mode dev-container` -> `auto_create_topics_enabled = true`): writing to a
  missing topic creates it silently with default settings. Always create topics by hand; scripts check at startup (Q29).
- Redpanda TRIAL license expired around 2026-11-20 (warning printed by `rpk`); on 2026-12-03 Redpanda still works.
  If it behaves strangely, start from here.
- `producer.py` has not been tested for failures yet (Redpanda stopped while running, etc.).
  The table in `step-03-commands.md` lists the tests.
- `step-03.md` theory still describes the typed bronze in places (e.g. "write Parquet" with schema/partitioning
  from step 02): to align with the raw bronze decision.

## Next steps

1. ~~Luca runs `consumer.py` part 2~~ done 2026-11-19.
2. ~~Change step 02 to raw bronze~~ dropped 2026-11-19: step 02 stays typed as a learning exercise;
   the real bronze/silver/gold structure starts from step 03 (note added at the top of `step-02.md`).
3. `consumer.py` parts 3-5; run it; check the Parquet files and `rpk group describe parquet-writer`.
4. Failure tests: stop the consumer for a minute (lag grows then falls), kill it right after a write
   (do duplicates appear?), stop the producer (what is lost and why the log cannot help).
5. Update `step-03.md` (hands-on part, status, raw bronze) and `step-03-questions.md`.
6. **Step 04A, dbt only** (`learning/04a-dbt-silver-gold/`): no Docker, no Redpanda. Input = a frozen copy of
   bronze Parquet files from step 03's `consumer.py` (with a few broken payloads on purpose). dbt-duckdb silver:
   parse the raw payload, typed contract, error table, dedup on `(oper, veh, tsi)`; then gold.
7. **Step 04B, the whole chain with local IaC** (`learning/04b-pipeline-iac/`): starts from scratch (no container,
   no volume, no topics). Part 0 = Docker + `local_iac_create_topics.sh` (separate idempotent script, NOT inside
   `docker-compose.yml`; comment at the top: local-only stand-in for real IaC such as Terraform / Fabric deployment,
   not for the cloud). Part 1 = producer + consumer (copied from 03) + dbt project (copied from 04A), all run by hand.
8. Step 05: Dagster vs Airflow decision, lag and freshness alerts, **DLQ alert** (notify when
   `hsl.tram.positions.dead` grows), compaction of small files.
9. Step 06: Fabric (Eventstream accepts Kafka clients, so the producer code carries over).
   In Fabric the DLQ becomes an error table where the parsing happens (to verify in step 06).
10. Later, after Fabric: a connection with Databricks too (wish, not planned in detail yet).

## Housekeeping

- The root `README.md` is not updated yet on purpose; only `learning/learning_readme.md` is current.
- `learning/.gitignore` ignores `**/data/`, `**/samples/`, `**/failed/`, `*.jsonl`, `*.parquet`, `*.tmp`, `__pycache__/`.
  The root `.gitignore` is the standard Python template.
- Computer transfer done 2026-12-10: project, Claude conversation and memory now on the new PC
  (`C:/Users/LucaBarsottini/Code/helsinki-transport-tracker`).
