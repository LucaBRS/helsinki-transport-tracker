"""
Step 03 - Test script: crash after the write, before the commit (failure test b).

Same as consumer.py, plus one switch: with --crash the script kills itself right after
the FIRST batch is written to Parquet, before the dead letter flush and before the commit.
That is the worst moment for at-least-once: the file exists, the bookmark did not move.
The next run reads the same messages again -> duplicates? (look at the file names).
New code compared to consumer.py is marked with "NEW in part 6".

Own group and own folder, so the real bronze is never touched:
  group  = debug-crash
  folder = learning/03-redpanda-kafka/data/bronze_part6/

Run 1: uv run learning/03-redpanda-kafka/consumer_6_just_crash_after_write.py --crash
Run 2: uv run learning/03-redpanda-kafka/consumer_6_just_crash_after_write.py
Needs: Redpanda running and both topics created.
"""

import json
import os
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer, Producer, TopicPartition


# ----------------------------------------------------------------------------
# 1. Configuration
# ----------------------------------------------------------------------------

KAFKA_BOOTSTRAP = "localhost:19092"     # external address of Redpanda (details in producer.py)
SOURCE_TOPIC = "hsl.tram.positions"
DEAD_TOPIC = "hsl.tram.positions.dead"

# NOT "parquet-writer": this script commits, and its bookmark must not be the real consumer's.
GROUP_ID = "debug-crash"                                       # CHANGED in part 6

# A batch is due when the first of these two limits is reached.
# Analogy: the box leaves when it is FULL, or when the TRUCK passes, whichever comes first.
BATCH_MAX_MESSAGES = 500
BATCH_MAX_SECONDS = 60

# How long one poll() waits for a message before giving up and returning None.
POLL_TIMEOUT_SECONDS = 1.0

# How long flush() may wait for Redpanda to confirm the dead letters.
DEAD_FLUSH_TIMEOUT_SECONDS = 10

# Data lives next to this script, not in the current directory ("data/" is in .gitignore).
SCRIPT_FOLDER = Path(__file__).resolve().parent
OUTPUT_DIR = SCRIPT_FOLDER / "data" / "bronze_part6"          # CHANGED in part 6

# NEW in part 6: "--crash" on the command line = die right after the first write.
# sys.argv is the list of words typed after "python": [script name, --crash, ...].
CRASH_AFTER_WRITE = "--crash" in sys.argv

# Topics this script needs. It only CHECKS that they exist: creating them is setup
# (step-03-commands.md, section 2).
REQUIRED_TOPICS = [SOURCE_TOPIC, DEAD_TOPIC]

# The bronze contract: describes the CONTAINER, not the content (see consumer_2_just_test_broken_msg.py).
BRONZE_SCHEMA = pa.schema(
    [
        pa.field("received_at", pa.timestamp("us", tz="UTC")),   # when the PRODUCER received it
        pa.field("mqtt_topic", pa.string()),                     # full MQTT topic (route, vehicle, ...)
        pa.field("kafka_key", pa.string()),                      # operator/vehicle
        pa.field("kafka_partition", pa.int32()),                 # where it was in Redpanda:
        pa.field("kafka_offset", pa.int64()),                    # useful to trace a row back
        pa.field("payload", pa.string()),                        # the HSL message, untouched
    ]
)


# ----------------------------------------------------------------------------
# 2. State
# ----------------------------------------------------------------------------

# Dead letter deliveries, counted by dead_delivery_report() (same idea as stats in producer.py).
dead_stats = {"delivered": 0, "failed": 0}


# ----------------------------------------------------------------------------
# 3. Clients
# ----------------------------------------------------------------------------

def create_consumer():
    return Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": GROUP_ID,
        "enable.auto.commit": False,        # we commit by hand, only after the file is written
        "auto.offset.reset": "earliest",    # first run (no bookmark yet): start from the oldest message
    })


def create_dead_producer():
    # A second client inside the consumer: the one that carries broken parcels
    # to the "broken" shelf (the .dead topic).
    return Producer({"bootstrap.servers": KAFKA_BOOTSTRAP})


# ----------------------------------------------------------------------------
# 4. Startup check
# ----------------------------------------------------------------------------

def check_topics(consumer):
    # Fail early and clearly if Redpanda is down or a topic is missing.
    # list_topics() without a topic name only READS the list: no auto-creation.
    try:
        metadata = consumer.list_topics(timeout=5)
    except Exception as error:
        print("Cannot reach Redpanda at", KAFKA_BOOTSTRAP, "-", error)
        print("Is Docker running and 'docker compose up -d' done?")
        sys.exit(1)

    missing = 0
    for topic in REQUIRED_TOPICS:
        if topic not in metadata.topics:
            print("Topic", topic, "does not exist.")
            missing = missing + 1

    if missing > 0:
        print("Create the missing topics with the commands in learning/03-redpanda-kafka/step-03-commands.md (section 2).")
        sys.exit(1)


# ----------------------------------------------------------------------------
# 5. Parsing: one Kafka message -> (row, None) if good, (None, reason) if broken
#    (copied from consumer_2_just_test_broken_msg.py, tested there)
# ----------------------------------------------------------------------------

def parse_iso_utc(value):
    # A final "Z" means UTC; Python wants "+00:00" instead.
    fixed_value = value.replace("Z", "+00:00")
    return datetime.fromisoformat(fixed_value)


def decode_key(key_bytes):
    # The key can be missing (the producer sends None when the topic has no vehicle).
    if key_bytes is None:
        return None
    return key_bytes.decode("utf-8", errors="replace")


def parse_message(value, key_bytes, partition, offset):
    # Two checks only. The payload is NOT opened: judging it is silver's job.

    # Check 1: the envelope written by producer.py must be readable.
    try:
        envelope = json.loads(value)
        row = {
            "received_at": parse_iso_utc(envelope["received_at"]),
            "mqtt_topic": envelope["mqtt_topic"],
            "kafka_key": decode_key(key_bytes),
            "kafka_partition": partition,
            "kafka_offset": offset,
            "payload": envelope["payload"],
        }
    except (ValueError, KeyError, TypeError, AttributeError):
        return None, "bad envelope"

    # Check 2: the row must respect the bronze contract, one message at a time.
    try:
        pa.Table.from_pylist([row], schema=BRONZE_SCHEMA)
    except (pa.ArrowInvalid, pa.ArrowTypeError):
        return None, "schema mismatch"

    return row, None


# ----------------------------------------------------------------------------
# 6. Writing Parquet: one batch -> one file per date/hour folder
#    (partition_dir, group_by_partition and the atomic write are adapted from step 02)
# ----------------------------------------------------------------------------

def partition_dir(base, received_at):
    # Bronze is partitioned by ARRIVAL time (received_at), in UTC: the payload is not
    # opened here, so the event time (tst) is unknown. Silver deals with event time.
    utc_time = received_at.astimezone(timezone.utc)
    date_text = utc_time.strftime("%Y-%m-%d")       # e.g. "2026-11-19"
    hour_text = utc_time.strftime("%H")             # e.g. "16"
    return base / ("date=" + date_text) / ("hour=" + hour_text)


def group_by_partition(rows, base):
    # KEY IDEA: a Parquet file cannot grow. It is written in one go and closed, rows can
    # never be appended later. So the rows of the same folder must be collected in memory
    # FIRST, then written together as ONE file. Checking "does the folder exist?" is not
    # enough: that is only the shelf (mkdir handles it), the problem is the file.
    # Analogy: empty the box on the table and make one pile per archive shelf.
    # ("group" = a Python dictionary folder -> rows, NOT the Kafka consumer group.)
    # Returns a dictionary: folder -> list of the rows that belong in it.
    groups = {}
    for row in rows:
        folder = partition_dir(base, row["received_at"])
        if folder not in groups:
            groups[folder] = []
        groups[folder].append(row)
    return groups


def file_name(rows):
    # Name from the Kafka position of the rows: p<partition>-o<first offset>-o<last offset>.
    # From the name you know where in the log the rows come from, and two files whose
    # offsets overlap show duplicates. Zero padding keeps name order = offset order;
    # 12 digits because at ~60 messages/s six digits would run out in about 5 hours.
    # (The topic has 1 partition, so all rows of one batch share the same partition.)
    first_row = rows[0]
    last_row = rows[len(rows) - 1]
    partition_text = str(first_row["kafka_partition"])
    first_text = str(first_row["kafka_offset"]).zfill(12)
    last_text = str(last_row["kafka_offset"]).zfill(12)
    return "p" + partition_text + "-o" + first_text + "-o" + last_text + ".parquet"


def write_parquet_atomic(rows, path):
    # Analogy: the folder is prepared on the table and goes on the shelf only when closed.
    # Readers looking for *.parquet (dbt in step 04A) never see a half-written .tmp file.
    tmp_path = path.with_name(path.name + ".tmp")
    table = pa.Table.from_pylist(rows, schema=BRONZE_SCHEMA)
    pq.write_table(table, tmp_path, compression="snappy")
    # os.replace = rename, all or nothing on the same disk (and it overwrites an existing file).
    os.replace(tmp_path, path)


def write_batch(rows, base=OUTPUT_DIR):
    # Returns the list of the files written.
    written = []
    groups = group_by_partition(rows, base)
    for folder in groups:
        folder.mkdir(parents=True, exist_ok=True)
        group = groups[folder]
        path = folder / file_name(group)
        write_parquet_atomic(group, path)
        written.append(path)
    return written


# ----------------------------------------------------------------------------
# 7. Dead letters: broken message -> .dead topic, untouched, with a "post-it" in the headers
# ----------------------------------------------------------------------------

def dead_delivery_report(error, kafka_message):
    # Called by the library (inside poll/flush) after Redpanda confirmed the dead letter, or gave up.
    if error is not None:
        dead_stats["failed"] = dead_stats["failed"] + 1
        print("!! dead letter delivery failed:", error)
    else:
        dead_stats["delivered"] = dead_stats["delivered"] + 1


def send_to_dead(dead_producer, msg, reason):
    # Analogy: the damaged parcel goes to the "broken" shelf AS IT IS, with a post-it on top.
    # value and key: the original bytes, untouched (a broken message may not even be text,
    # so wrapping it in JSON would change the evidence).
    # headers: the post-it, separate from the content.
    headers = [
        ("reason", reason),
        ("source_topic", msg.topic()),
        ("source_partition", str(msg.partition())),
        ("source_offset", str(msg.offset())),
    ]
    dead_producer.produce(
        DEAD_TOPIC,
        key=msg.key(),
        value=msg.value(),
        headers=headers,
        on_delivery=dead_delivery_report,
    )
    # produce() only queues the message; poll(0) lets the library run callbacks
    # of earlier deliveries without waiting.
    dead_producer.poll(0)


# ----------------------------------------------------------------------------
# 8. The batch: is it due? then write -> flush -> commit
# ----------------------------------------------------------------------------

def batch_is_due(buffer, read_count, batch_started):
    # The box is full...
    if read_count >= BATCH_MAX_MESSAGES:
        return True
    # ...or the truck has come. monotonic() is a stopwatch that only goes forward.
    elapsed = time.monotonic() - batch_started
    if elapsed >= BATCH_MAX_SECONDS:
        return True
    return False


def finish_batch(consumer, dead_producer, buffer, broken, last_msg):
    read_count = len(buffer) + broken

    if read_count == 0:
        # Nothing read in this window: nothing to write and nothing to commit
        # (commit() with nothing to commit raises an error).
        print("WARNING: no messages in the last", BATCH_MAX_SECONDS, "s")
        return

    # 1) Write the good rows. If this fails, the exception stops the script BEFORE the commit.
    written = []
    if len(buffer) > 0:
        written = write_batch(buffer)

    # >>> NEW in part 6 -------------------------------------------------------
    # Simulated crash (power cut, kill -9). os._exit() ends the process AT ONCE:
    # no except, no finally, no consumer.close(), no commit. Analogy: pulling the plug,
    # not closing the shop. Because close() is skipped, Redpanda only notices the member
    # is gone after the session timeout (~45 s): run 2 may wait that long before reading.
    if CRASH_AFTER_WRITE:
        print("CRASH (simulated) after writing:")
        for path in written:
            print("   ", path.relative_to(SCRIPT_FOLDER))
        print("NOT committed: the bookmark did not move.")
        os._exit(1)
    # <<< end NEW in part 6 ---------------------------------------------------

    # 2) Make sure the broken messages are safe in the .dead topic.
    #    flush() returns how many messages are still waiting in the queue.
    still_queued = dead_producer.flush(DEAD_FLUSH_TIMEOUT_SECONDS)
    if still_queued > 0 or dead_stats["failed"] > 0:
        raise RuntimeError("Dead letters not delivered (" + str(still_queued) + " still queued, "
                           + str(dead_stats["failed"]) + " failed): NOT committing.")

    # 3) Only now move the bookmark. asynchronous=False: wait until Redpanda confirms it.
    # The bookmark is set EXPLICITLY: "the next message to read is the one after the last
    # message HANDLED (in the buffer or sent to .dead)". A plain commit() would save
    # "wherever poll() has arrived": if Ctrl+C fell between poll() and handle_message(),
    # that one message would be committed without being written, so lost.
    # The bookmark points to the NEXT message to read, hence offset + 1.
    next_offset = last_msg.offset() + 1
    bookmark = TopicPartition(last_msg.topic(), last_msg.partition(), next_offset)
    consumer.commit(offsets=[bookmark], asynchronous=False)

    print("batch done:", len(buffer), "rows in", len(written), "file(s),", broken, "dead letter(s),",
          "committed up to offset", next_offset)
    for path in written:
        print("   ", path.relative_to(SCRIPT_FOLDER))


# ----------------------------------------------------------------------------
# 9. The loop
# ----------------------------------------------------------------------------

def handle_message(msg, buffer, dead_producer):
    # Returns 1 if the message was broken, 0 otherwise (so the loop can count them).
    row, reason = parse_message(msg.value(), msg.key(), msg.partition(), msg.offset())
    if reason is not None:
        print("broken message at offset", msg.offset(), "-", reason, "-> dead letter")
        send_to_dead(dead_producer, msg, reason)
        return 1
    buffer.append(row)
    return 0


def close_shift(consumer, dead_producer, buffer, broken, last_msg):
    # Analogy: at the end of the shift the worker does not leave the half-full box on the
    # table: he files it, writes the register, then clocks out.
    print()
    print("Ctrl+C: closing the shift, writing the last batch... (Ctrl+C again = stop now, no commit)")
    if len(buffer) + broken == 0:
        print("Nothing in the buffer: nothing to write, nothing to commit.")
        return
    finish_batch(consumer, dead_producer, buffer, broken, last_msg)


def run_loop(consumer, dead_producer):
    buffer = []                          # the box being filled
    broken = 0                           # broken messages in this window
    batch_started = time.monotonic()     # when this box was started
    last_msg = None                      # last message HANDLED (used for the commit)

    # The try is HERE, because the buffer lives here (Ctrl+C must still see it).
    try:
        while True:
            # Analogy: go to the mailbox. A letter -> take it. Empty -> wait 1 s, come back empty-handed (None).
            msg = consumer.poll(POLL_TIMEOUT_SECONDS)

            if msg is None:
                pass                     # nothing arrived: only the timer check below
            elif msg.error():
                # Not a data record: an event or an error from the client library.
                print("Kafka event:", msg.error())
            else:
                broken = broken + handle_message(msg, buffer, dead_producer)
                last_msg = msg           # set only AFTER the message is handled

            # Checked on EVERY turn, also after None.
            if batch_is_due(buffer, len(buffer) + broken, batch_started):
                finish_batch(consumer, dead_producer, buffer, broken, last_msg)
                buffer = []
                broken = 0
                batch_started = time.monotonic()
    except KeyboardInterrupt:
        # First Ctrl+C: close the shift in order. A second Ctrl+C during close_shift
        # raises a new KeyboardInterrupt that goes up to main(): stop at once, no commit.
        close_shift(consumer, dead_producer, buffer, broken, last_msg)


# ----------------------------------------------------------------------------
# 10. Main
# ----------------------------------------------------------------------------

def main():
    consumer = create_consumer()
    dead_producer = create_dead_producer()
    try:
        check_topics(consumer)
        print("Redpanda OK, topics", SOURCE_TOPIC, "and", DEAD_TOPIC, "found.")
        print("Group:", GROUP_ID, "| batch:", BATCH_MAX_MESSAGES, "messages or", BATCH_MAX_SECONDS, "s")
        print("Output:", OUTPUT_DIR)
        print("Crash after the first write:", CRASH_AFTER_WRITE)    # NEW in part 6

        # Join the group; Redpanda assigns the partition (rebalance), it can take a few seconds.
        consumer.subscribe([SOURCE_TOPIC])
        print("Subscribed to", SOURCE_TOPIC, "- waiting for the partition... (Ctrl+C to stop)")

        run_loop(consumer, dead_producer)
        print("Shift closed cleanly.")
    except KeyboardInterrupt:
        # We only get here with a SECOND Ctrl+C (during the final write),
        # or with Ctrl+C before the loop started. Nothing committed: the next run reads again.
        print("Stopped at once by Ctrl+C: the last batch was NOT committed (it will be read again).")
    finally:
        # Any other error (disk full, dead letters not delivered, ...) is NOT caught:
        # the script stops loudly with the traceback, without committing.
        # Leave the group cleanly (otherwise Redpanda waits ~45 s before noticing we left).
        consumer.close()


if __name__ == "__main__":
    main()
