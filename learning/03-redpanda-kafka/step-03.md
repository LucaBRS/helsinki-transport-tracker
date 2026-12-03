# Step 03: Redpanda / Kafka, a log that doesn't lose data

**Goal**: put a durable "record" between the HSL broker and the files, so that if our script stops the messages are not lost.

```
HSL broker ──► producer ──► Redpanda (log) ──► consumer ──► Parquet
```

## Theory

### L1. Why put a log in the middle?

Today's pipeline (step 02) is:

```
HSL broker ──► our script (receives AND writes) ──► files
```

One program does two jobs, and that has three consequences:

- if the script is off, the messages are lost, because the HSL broker keeps no history;
- if it crashes, the buffer in memory is lost;
- if we want to change how we write files, we have to stop receiving too.

The idea: split it in two and put a **durable log** between them.

```
HSL broker ──► [producer] ──► LOG (Redpanda) ──► [consumer] ──► files
                tiny, always on                   can stop, restart, be rewritten
```

- The **producer** only receives from MQTT and appends to the log. It is small, so it rarely needs to change.
- The **consumer** reads from the log and writes Parquet. It can stop, crash or be rewritten, and the messages wait in the log.

**What a log is.** An ordered sequence of messages written to disk, always at the end:

```
position:  0   1   2   3   4   5   6 ...
           m   m   m   m   m   m   m  ──► new messages are added here
```

- Messages are **kept** for a set time (for example 7 days). Reading does **not** delete them.
- Each reader remembers its own position, so it can resume after a stop and can also go back and read from the start again.

An analogy: the MQTT broker is a live radio broadcast (if you are not listening, it is gone). A log is a recording: you can listen later, pick up where you stopped, or replay it from the beginning.

**Redpanda vs Kafka.** Kafka is the original system that defined this idea. Redpanda speaks the same protocol, so the same client libraries and tools work, but it is simpler to run locally (one program, no extra components). What you learn about Kafka applies to Redpanda.

**Honest limits.** A log does not remove every risk:

- if the *producer* is down, we still lose the messages of that period (but it is tiny and simple, so it fails far less often);
- if HSL sends nothing, there is nothing to save;
- a log is not a database: you do not query it, you read it in order.

### L2. The vocabulary

| Word | Meaning | In our project |
|---|---|---|
| **Topic** | a named log, one kind of message | something like `hsl.tram.positions` |
| **Partition** | a topic can be split into independent logs, each one ordered; used to read in parallel when volume is big | very few needed (about 55 messages per second), maybe one |
| **Key** | an optional value attached to a message; the same key always goes to the same partition | the vehicle number |
| **Offset** | the position number of a message inside a partition: 0, 1, 2, 3... | "message 4,512 of partition 0" |
| **Consumer** | a program that reads from the log | the Parquet writer |
| **Consumer group** | a name shared by consumers that work together; the log remembers the group's last processed offset | `parquet-writer` |

Why the key is the vehicle number: **order is guaranteed only inside one partition**. With the vehicle as the key, each tram's events stay in the order they were sent. Order between different trams does not matter to us.

Different groups keep their own positions and read the same messages independently. Later we could add a second group for a live dashboard, and neither would disturb the other.

**Who creates a topic?** Normally we do, by hand, choosing partitions and retention
(`rpk topic create hsl.tram.positions -p 1 -c retention.ms=604800000`). But a broker can also create
topics **automatically**: when a producer writes to a topic that does not exist, the broker creates it
on the spot, with default settings.

- **Development mode** (our `docker-compose.yml` starts Redpanda with `--mode dev-container`):
  auto-creation is **on** (`auto_create_topics_enabled = true`). Handy for quick tests.
- **Production**: auto-creation is normally **off** (Redpanda's default outside dev mode; in Kafka
  teams usually turn it off). Topics are created on purpose, with the right settings.

Why it matters: with auto-creation on, a typo in a topic name (`hsl.tram.postions`) does not give an error,
it silently creates a new, empty topic with the wrong retention, and the data ends up there.
So in our scripts we create topics by hand and check at startup that they exist (`producer.py` does it).

### L3. The bookmark: committing

Think of the log as a very long book, one line per message, numbered by offset. The consumer reads from top to bottom and keeps a **bookmark**. Putting in the bookmark is called **committing** the offset.

- The bookmark is stored **by the log**, not by the consumer.
- So if the consumer crashes, the bookmark is still there, and on restart the consumer opens the book at the bookmark.

### L4. Delivery guarantees

For every batch, the consumer must do two things: **A.** write the Parquet file, **B.** move the bookmark. It cannot do both at the same instant, so the order matters if a crash falls between them. Take lines 4000-4499 as the batch.

**Order 1: bookmark first, then write**

```
B. bookmark moves to 4500
   --- crash ---
A. (the file was never written)
```

On restart the consumer starts at 4500. Lines 4000-4499 are **never written, and nobody notices**. Data is lost. This is called *at-most-once*.

**Order 2: write first, then bookmark**

```
A. file with lines 4000-4499 is written
   --- crash ---
B. (the bookmark never moved, still at 4000)
```

On restart the consumer reads 4000-4499 again and writes them a **second time**. Nothing is lost, but those lines now exist twice. This is called *at-least-once*.

**We choose Order 2.** Lost data cannot be recovered; duplicate data can be removed later in silver with the key `(oper, veh, tsi)`. So we accept duplicates and never accept loss.

(A third option, *exactly-once*, exists in Kafka for specific setups such as Kafka-to-Kafka with transactions. Between Kafka and an external system like a folder of files it is hard to guarantee. In practice teams use at-least-once plus deduplication.)

Duplicates can now come from three places:

| Source | Cause |
|---|---|
| HSL / MQTT | each event arrives 4 times (observed, cause unknown) |
| Producer | it sends a message, the confirmation is lost, it retries |
| Consumer | crash between writing and committing, then re-reading |

All three are removed by the same rule in silver, so bronze can stay simple and keep everything.

The key point: the log does not make the pipeline reliable by itself. **Reliability comes from the order of your own steps**: write first, commit after, and make duplicates harmless.

### L5. Lag and retention

**Lag** is how far behind the consumer is: the number of messages between its bookmark and the end of the log.

```
last message in the log:   5000
consumer bookmark:         4500
lag = 500 messages  (about 9 seconds of data at 55 messages per second)
```

Do not judge the lag by one reading. **Look at the trend.** Our producer delivers about 3,300 messages per minute.

```
Healthy (steady, wobbles around a small number):   300, 280, 320, 290
Problem (keeps rising):                            300, 3,600, 6,900, 10,200
```

In the second case the lag grows by 3,300 per minute, exactly the arrival rate, so the consumer is processing nothing (crashed or stuck). If it grew by less than 3,300 per minute (for example 1,600), the consumer would be running but too slow. A lag of 5,000 that stays at 5,000 is a consumer that is behind but coping; a lag of 200 that grows every minute is the dangerous one.

The consumer **does not erase** messages: the lag drops because the bookmark moves forward.

**Retention.** The log does not keep messages forever: it removes old ones after a set time or size, for example 7 days. If the consumer is stopped so long that its bookmark points to a message already removed, those messages are lost for good. So retention must be longer than the longest outage we want to survive.

### L6. Broken messages: the dead letter queue (DLQ)

In `mqtt_to_parquet.py`, a message that cannot be processed (broken JSON, no `tst`) is counted as "bad" and **thrown away**. With a log that causes two problems:

1. **We lose the evidence**: we never learn what was wrong, and we cannot reprocess after fixing the cause.
2. **It can block everything**: if a broken message makes the consumer crash, on restart it reads the same message, crashes again, and loops forever, with all the good messages stuck behind it (a "poison message").

The fix is a **dead letter queue**: a separate topic, something like `hsl.tram.positions.dead`. When the consumer finds a message it cannot process, it:

- writes it to the DLQ together with the reason (for example "no `tst`");
- moves its bookmark forward as if the message were handled;
- continues with the next good message.

Benefits: a trace of what went wrong, the main flow is never blocked, and the messages can be replayed once the cause is fixed. An analogy: a post office puts a letter with an unreadable address in a "problem letters" box, instead of throwing it away or letting it block the conveyor belt.

### L7. Writing bronze: one batch, one file per folder

> **Key idea: a Parquet file cannot grow** (C2 of step 02). It is written in one go and closed; rows can never be
> appended later. So all the rows that belong in the same folder must be **collected in memory first** and then
> written together as **one** file.

Bronze is partitioned by arrival time: `data/bronze/date=YYYY-MM-DD/hour=HH/`. One batch of 500 messages can touch
more than one folder. In the part 3 test, one batch held messages received on 2026-11-18 at 14:xx and on
2026-11-19 at 16:xx (two producer runs, one after the other in the log).

So before writing, the consumer splits the batch by folder (`group_by_partition`), then writes one file per folder:

```
batch (500 rows)
   ├── received_at 2026-11-18 14:xx  ->  date=2026-11-18/hour=14/p0-o...-o....parquet
   └── received_at 2026-11-19 16:xx  ->  date=2026-11-19/hour=16/p0-o...-o....parquet
```

Analogy: the warehouse worker empties the box on the table, makes **one pile per archive shelf**, and puts each
pile into a new, closed folder. He does not walk to the archive with one sheet at a time.

Why "check if the folder exists, then write the row" does not work (Q31):

| alternative | result |
|---|---|
| one file per row | 500 files of 1 row per batch: the small files problem, much worse |
| re-open the file, add the row, rewrite it | slow, and no longer an atomic write of a closed file |

Two notes:
- Whether the folder exists is a different question ("is there a shelf?"), already handled by
  `mkdir(parents=True, exist_ok=True)`.
- "group" in `group_by_partition` is just a Python dictionary `folder -> rows`, **not** the Kafka consumer group.

### The whole of step 3 in one picture

```
HSL ──MQTT──► producer ──► TOPIC (log, kept 7 days, key = vehicle)
                              │
                              ▼
                  consumer, group "parquet-writer"
                    1. read a batch (offsets 4000-4499)
                    2. write Parquet (atomic)
                    3. commit offset          ← after writing = at-least-once
                    bad message ──► dead-letter topic
                              │
                  lag = newest offset - committed offset  (watched over time)
```

The same picture as an analogy (a courier and a warehouse):

| Piece | In the analogy | What it does |
|---|---|---|
| **HSL MQTT** | The sorting centre | Broadcasts tram positions to whoever is connected **right now**. It keeps nothing: if nobody is listening, the parcel is lost. |
| **`producer.py`** | The courier | Waits at the sorting centre, takes every parcel, adds a label (the envelope with `mqtt_topic` and `received_at`) and carries it to the warehouse. |
| **Redpanda** | The warehouse | Puts parcels on numbered shelves in order (the offsets), keeps them 7 days, then throws them away. |
| **`consumer.py`** | The warehouse worker | Takes parcels from the shelves, files them into Parquet folders, and marks in the register (`__consumer_offsets`) which shelf it has reached. |
| **Parquet files (bronze)** | The permanent archive | Data stays here for good. |

Two things follow from it:

1. **If the warehouse worker stops**, parcels wait on the shelves; on restart it continues from its mark in the register. This is why Redpanda sits in the middle.
2. **If the courier stops**, the sorting centre's parcels are lost, and the warehouse cannot help: it never received them.

Redpanda never fetches data by itself: the topic fills only while `producer.py` runs. And the shelf numbers keep growing even after old parcels are thrown away (for example the topic can be empty with the next offset at 905).

## Exercise

**Everything by hand, on purpose.** In this step the infrastructure is set up manually: `docker compose up`,
`rpk topic create` for each topic, settings typed on the command line. The goal is to understand *why*
each piece exists and what each option does (partitions, retention, groups). Automation comes in step 04B,
which starts again from scratch with a local IaC script: you can only automate well what you have done by hand.

**Prerequisite:** Docker installed (check with `docker --version`). *Status: done, Docker Desktop works and Redpanda runs.*

Planned in three small pieces, each tested before the next (to be refined when we get to the code):

1. `docker-compose.yml` that starts Redpanda and its web console.
2. Producer: MQTT in, Redpanda topic out, with the vehicle number as the key.
3. Consumer: the batching, schema, partitioning and atomic write from step 02, reading from the topic, committing after writing, and sending bad messages to the DLQ.

**The consumer, built in numbered snapshots.** Each part is its own runnable file, named by what it does; the
number is the order of creation. Each file is the previous one plus one new concept. In the code, new lines and
sections are marked `NEW in part N` (or `CHANGED in part N`), so searching for "NEW in part 4" shows only what
part 4 added. The final `consumer.py` is part 5 with the real group (`parquet-writer`) and folder (`data/bronze/`).

| File | New concept (marked `NEW in part N`) | Group | Writes / commits |
|---|---|---|---|
| `consumer_1_just_read_first_10.py` | subscribe, `poll()`, the pieces of a message (key, value, partition, offset) | `debug-reader` | no / no |
| `consumer_2_just_test_broken_msg.py` | startup topic check, `BRONZE_SCHEMA`, `parse_message` (bad envelope / schema mismatch), hand-made broken examples | (never reads) | no / no |
| `consumer_3_just_poll_and_buffer.py` | the poll loop, the buffer, batch due at 500 rows or 60 s (`time.monotonic()`), WARNING on an empty window | `debug-poll-buffer` | no / no |
| `consumer_4_just_write_and_commit.py` | one file per date/hour folder, atomic write, offset file names, dead letters with headers, order write -> flush -> commit | `debug-write-commit` | yes / yes |
| `consumer_5_just_clean_shutdown.py` | clean Ctrl+C (last batch written and committed), explicit commit of the last HANDLED offset | `debug-clean-shutdown` | yes / yes |

Things to verify once it runs:

- Stop the consumer for a minute and restart it: is anything missing in bronze? (The lag should grow while it is stopped, then fall.)
- Stop the producer for a minute: what is missing, and why can't the log help?
- In the console, find the topic, its partition and the consumer group's offset.
- Kill the consumer right after it writes a file: do the same messages appear twice?

## Status

- Theory: done.
- `docker-compose.yml` (Redpanda + console): done, running.
- `producer.py` (MQTT to Redpanda, key = operator/vehicle, async produce, flush at exit): done, run on my PC and it works.
- Consumer: parts 1-4 done and run on my PC (see the table above); part 5 written, to test; then `consumer.py`.

Commands to repeat the tests: `step-03-commands.md`. Questions and answers: `step-03-questions.md`. Thread diagram: `threads.png`.

## My notes

_(to fill in)_