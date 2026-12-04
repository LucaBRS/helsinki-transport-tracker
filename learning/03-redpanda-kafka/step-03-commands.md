# Step 03: commands to recreate the tests

Run from the project root in Git Bash, unless said otherwise. Docker Desktop must be running.

## 1. Start and stop Redpanda

```bash
# start Redpanda + console (from the step 03 folder)
cd learning/03-redpanda-kafka
docker compose up -d
cd ../..

docker ps                                   # redpanda-0 and redpanda-console should be listed
# web console:  http://localhost:8080

# stop, KEEPING the messages (the volume stays)
docker compose -f learning/03-redpanda-kafka/docker-compose.yml down

# stop and DELETE everything, messages included (removes the volume)
docker compose -f learning/03-redpanda-kafka/docker-compose.yml down -v
```

## 2. Topic management (rpk inside the container)

```bash
docker exec redpanda-0 rpk topic list
docker exec redpanda-0 rpk topic create hsl.tram.positions -p 1 -c retention.ms=604800000
docker exec redpanda-0 rpk topic create hsl.tram.positions.dead -p 1 -c retention.ms=2592000000   # dead letters, 30 days
docker exec redpanda-0 rpk topic describe hsl.tram.positions        # config
docker exec redpanda-0 rpk topic describe hsl.tram.positions -p     # partitions, high watermark = number of messages
docker exec redpanda-0 rpk topic delete hsl.tram.positions          # clean start: delete, then create again
```

## 3. Manual produce / consume (to see how the log behaves)

```bash
# write one message
echo "hello" | docker exec -i redpanda-0 rpk topic produce hsl.tram.positions

# read the first 3 messages (run it twice: same messages, reading deletes nothing)
docker exec redpanda-0 rpk topic consume hsl.tram.positions -n 3

# read only the newest messages
docker exec redpanda-0 rpk topic consume hsl.tram.positions -o -3 -n 3
```

## 4. The real producer

```bash
uv add confluent-kafka                              # once
uv run learning/03-redpanda-kafka/producer.py       # Ctrl+C to stop
```

Expected: `Redpanda OK`, `Connected`, two `Subscribed`, a counter line every 10 s
(`received` about 550 per 10 s), and at Ctrl+C a `Done:` line with `delivered = received`,
`failed = 0`, `dropped = 0`.

## 5. Check the result

```bash
docker exec redpanda-0 rpk topic describe hsl.tram.positions -p        # high watermark should match "delivered"
docker exec redpanda-0 rpk topic consume hsl.tram.positions -n 3       # key like 0040/00629, value = the envelope
```

## 6. Failure tests (what to expect)

| Test | How | Expected |
|---|---|---|
| Redpanda down at startup | `docker stop redpanda-0`, then run the producer | `Cannot reach Redpanda at localhost:19092 ...` and exit |
| Topic missing | delete the topic, run the producer | message with the `rpk topic create` command, exit |
| Redpanda stops while running | `docker stop redpanda-0` during the run, wait 30 s, then `docker start redpanda-0` | `received` keeps growing, `delivered` stalls, then catches up (or `dropped` / `failed` grow if the outage is long). Note what you see |
| Ctrl+C with messages in the queue | press Ctrl+C during a busy moment | `Done:` shows `delivered = received`, no "NOT sent" warning |
| Data survives a restart | `docker compose down`, then `up -d`, then `rpk topic describe ... -p` | same high watermark (the volume keeps the log) |

**Warning: topics can be created automatically.** With `--mode dev-container` Redpanda has
`auto_create_topics_enabled = true` (check: `docker exec redpanda-0 rpk cluster config get auto_create_topics_enabled`).
A producer writing to a missing topic creates it silently, with default settings instead of ours.
`producer.py` is protected because it checks the topic list at startup and exits, but a topic deleted
*while* it runs would come back with defaults. Always create topics by hand with `rpk topic create`
(also `hsl.tram.positions.dead`).

## 7. Useful Docker commands

```bash
docker logs redpanda-0 --tail 50        # last lines of the broker log
docker exec -it redpanda-0 bash         # a shell inside the container (exit to leave)
docker volume ls                        # the volume helsinki-redpanda_redpanda-0 should be there
```

## 8. The consumer: bookmark, clean stop, broken message

Run the consumer scripts from the project root, for example
`uv run learning/03-redpanda-kafka/consumer_5_just_clean_shutdown.py`.

```bash
# the bookmark of a group, seen from Redpanda (CURRENT-OFFSET, LOG-END-OFFSET, LAG)
docker exec redpanda-0 rpk group describe debug-write-commit

# send ONE broken message by hand (not JSON, no key), entering by the "service door":
#   echo ...         writes one line of text
#   |                passes that line as input to the next command
#   docker exec -i   runs a command INSIDE the container; -i keeps the input open, so the line gets in
#   rpk topic produce  sends every input line as one message to the topic
echo "questo non e JSON" | docker exec -i redpanda-0 rpk topic produce hsl.tram.positions

# read the newest dead letter: original value untouched + headers reason / source_topic / source_partition / source_offset
docker exec redpanda-0 rpk topic consume hsl.tram.positions.dead -o -1 -n 1
```

| Test | How | Expected |
|---|---|---|
| Bookmark | run `consumer_4` or `consumer_5`, Ctrl+C, run again | the second run starts after the last committed offset, not from the oldest message |
| Clean stop (part 5) | Ctrl+C once while the buffer has rows | `closing the shift`, a last `batch done ... committed up to offset N`, `Shift closed cleanly.` |
| Broken message | consumer running, then the `echo ... rpk topic produce` command above | `broken message at offset N - bad envelope -> dead letter`; at the next batch `1 dead letter(s)` |
| Dead letter content | `rpk topic consume ... .dead -o -1 -n 1` | value `questo non e JSON`, headers with `reason = bad envelope` and the source offset N |
| Lag (failure test a) | producer on, consumer off ~1 min, `rpk group describe parquet-writer`; then start `consumer.py` | consumer off: CURRENT-OFFSET fixed, LOG-END-OFFSET and LAG grow; consumer on: batches of 500 at once (catch-up), then LAG goes up and down between 0 and ~500 (commit once per batch) |
| Crash after write (failure test b) | `uv run learning/03-redpanda-kafka/consumer_6_just_crash_after_write.py --crash`, then the same command without `--crash` | run 1 writes one file and dies without commit; run 2 reads the same offsets again: same offsets + same `received_at` -> same folder and same file name -> the file is overwritten (no duplicate). A duplicate appears only if the batch boundaries differ between the two runs (overlapping file names) |

Result on 2026-12-03 (`consumer_5`, producer off): the broken message got offset 11542, the consumer printed
`broken message at offset 11542 - bad envelope -> dead letter`, then after 60 s
`batch done: 0 rows in 0 file(s), 1 dead letter(s), committed up to offset 11543` (no Parquet file, but the bookmark
moved on: a broken message does not block the queue). `rpk topic consume ... .dead` showed the message.
