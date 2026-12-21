

# Apache Kafka: Parallel Message Processing with Bash Scripts

## Overview

This tutorial runs a Java Kafka producer and **three Java consumer processes** in the same consumer group. The topic has three partitions, so Kafka can assign one partition to each consumer when all three are active.

| Setting | Value |
|---|---|
| Kafka broker | `localhost:9092` |
| Topic | `multi-partition-topic` |
| Partitions | `3` |
| Consumer group | `parallel-consumer-group` |
| Consumer instances | `3` |
| Java package | `com.example.kafka` |
| Build tool | Maven |

> Prerequisites: a running Kafka broker on `localhost:9092`, Java, Maven, and the project classes `TopicCreator.java`, `PartitionProducer.java`, and `PartitionConsumer.java`. The Java consumer must set `group.id=parallel-consumer-group` and subscribe to `multi-partition-topic`. The producer must send records to that topic. The examples assume `PartitionConsumer` supports a consumer name as its first CLI argument; if your class does not accept that argument, remove `-Dexec.args=...`.

## Project structure

<img src="Multiple_Partition_Bash_Scripts_media/media/image1.png" style="width:6.0in;height:6.0in" />


Multiple_Partition_ Bash_Scripts_media
All scripts below are run from the **project root**. Create the `scripts/` directory, then save each code block to the indicated filename.

## 1. Build the Java project

**`scripts/01-build.sh`**

```bash
#!/usr/bin/env bash
set -euo pipefail
mvn clean package
```

Run:

```bash
bash scripts/01-build.sh
```

## 2. Create the topic with three partitions

**`scripts/02-create-topic.sh`**

```bash
#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP_SERVER="${BOOTSTRAP_SERVER:-localhost:9092}"
TOPIC="${TOPIC:-multi-partition-topic}"

# Requires kafka-topics.sh on PATH, or use its full installation path.
kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER" \
  --create --if-not-exists \
  --topic "$TOPIC" \
  --partitions 3 \
  --replication-factor 1

kafka-topics.sh --bootstrap-server "$BOOTSTRAP_SERVER" \
  --describe --topic "$TOPIC"
```

Run:

```bash
bash scripts/02-create-topic.sh
```

> `--if-not-exists` does not change the partition count of an existing topic. If the topic already exists with fewer than three partitions, increase the count separately using `kafka-topics.sh --alter --partitions 3` after checking the consequences for key-to-partition mapping. Replication factor 1 is intended for a local single-broker demo.

**Example output (illustrative):**

```text
Topic: multi-partition-topic  PartitionCount: 3  ReplicationFactor: 1
Topic: multi-partition-topic  Partition: 0  Leader: 1
Topic: multi-partition-topic  Partition: 1  Leader: 1
Topic: multi-partition-topic  Partition: 2  Leader: 1
```

## 3. Start three Java consumers in parallel

**`scripts/03-start-consumers.sh`**

```bash
#!/usr/bin/env bash
set -euo pipefail

mkdir -p logs
: > logs/consumer-pids.txt

for i in 1 2 3; do
  name="consumer-$i"
  nohup mvn -q exec:java \
    -Dexec.mainClass=com.example.kafka.PartitionConsumer \
    -Dexec.args="$name" \
    > "logs/$name.log" 2>&1 &
  pid=$!
  printf '%s\n' "$pid" >> logs/consumer-pids.txt
  echo "Started $name (launcher PID $pid), log: logs/$name.log"
done

echo "Consumers are starting. Check group assignments before producing."
```

Run:

```bash
bash scripts/03-start-consumers.sh
```

**Example output (illustrative):**

```text
Started consumer-1 (launcher PID 23101), log: logs/consumer-1.log
Started consumer-2 (launcher PID 23102), log: logs/consumer-2.log
Started consumer-3 (launcher PID 23103), log: logs/consumer-3.log
Consumers are starting. Check group assignments before producing.
```

> Each `mvn exec:java` process must stay alive and poll Kafka continuously. `PartitionConsumer` should use `KafkaConsumer`, call `subscribe(...)`, and repeatedly call `poll(...)`. Kafka consumers are not thread-safe: this example uses **separate processes**, not multiple threads sharing one consumer. Start the consumers and wait for group assignment before sending records.

## 4. Check the consumer group

**`scripts/05-check-group.sh`**

```bash
#!/usr/bin/env bash
set -euo pipefail

BOOTSTRAP_SERVER="${BOOTSTRAP_SERVER:-localhost:9092}"
GROUP="${GROUP:-parallel-consumer-group}"

kafka-consumer-groups.sh \
  --bootstrap-server "$BOOTSTRAP_SERVER" \
  --describe --group "$GROUP" --members --verbose
```

Run:

```bash
bash scripts/05-check-group.sh
```

Expected after the group stabilizes: three active members, each assigned one of the three partitions. Member IDs and output format vary by Kafka version and assignment strategy. If members are missing, inspect `logs/consumer-*.log` and ensure the Java consumer uses the configured group ID.

## 5. Run the Java producer

**`scripts/04-run-producer.sh`**

```bash
#!/usr/bin/env bash
set -euo pipefail

mvn -q exec:java \
  -Dexec.mainClass=com.example.kafka.PartitionProducer
```

Run:

```bash
bash scripts/04-run-producer.sh
```

The producer class must actually send records to `multi-partition-topic`. For a predictable demo, have it send at least one record explicitly to each partition (0, 1, 2), or send enough varied keys/records to distribute across partitions. Simply having three partitions does not guarantee that every partition receives data in a short run.

**Illustrative producer log:**

```text
Sent: message-1 -> partition 0
Sent: message-2 -> partition 1
Sent: message-3 -> partition 2
Sent: message-4 -> partition 0
Sent: message-5 -> partition 1
Sent: message-6 -> partition 2
```

**Illustrative consumer logs after assignments settle:**

```text
# logs/consumer-1.log
consumer-1 received partition=0 message-1
consumer-1 received partition=0 message-4

# logs/consumer-2.log
consumer-2 received partition=1 message-2
consumer-2 received partition=1 message-5

# logs/consumer-3.log
consumer-3 received partition=2 message-3
consumer-3 received partition=2 message-6
```

> Actual consumer-to-partition assignments can differ. Kafka preserves ordering **within each partition**, not across all partitions. A single consumer in a group is assigned a partition at a time; a fourth consumer would typically remain idle with only three partitions.

## 6. View consumer logs

```bash
tail -f logs/consumer-1.log
```

Or inspect all three without following:

```bash
for i in 1 2 3; do
  echo "=== consumer-$i ==="
  tail -n 20 "logs/consumer-$i.log"
done
```

## 7. Stop the demo consumers

**`scripts/06-stop-consumers.sh`**

```bash
#!/usr/bin/env bash
set -euo pipefail

if [[ ! -f logs/consumer-pids.txt ]]; then
  echo "No PID file found."
  exit 0
fi

while IFS= read -r pid; do
  if [[ "$pid" =~ ^[0-9]+$ ]] && kill -0 "$pid" 2>/dev/null; then
    kill "$pid"
    echo "Sent SIGTERM to launcher PID $pid"
  fi
done < logs/consumer-pids.txt

rm -f logs/consumer-pids.txt
```

Run:

```bash
bash scripts/06-stop-consumers.sh
```

> This stops the Maven launcher processes recorded by the script. Depending on your Maven execution setup, inspect for any remaining Java processes. For production, use an appropriate process supervisor and graceful consumer shutdown.

## 8. Full example run: command order

Open a terminal in `kafka-multiple-partitions/` and ensure Kafka is running:

```bash
mkdir -p scripts logs
bash scripts/01-build.sh
bash scripts/02-create-topic.sh
bash scripts/03-start-consumers.sh
bash scripts/05-check-group.sh
bash scripts/04-run-producer.sh

# Inspect output
for i in 1 2 3; do tail -n 20 "logs/consumer-$i.log"; done

# Stop the demo
bash scripts/06-stop-consumers.sh
```

## 9. Partition and consumer behavior

| Partitions | Consumers in same group | Result |
|---:|---:|---|
| 3 | 1 | One consumer handles all three partitions |
| 3 | 2 | Partitions are distributed across two consumers |
| 3 | 3 | Each consumer can handle one partition |
| 3 | 4 | One consumer has no assigned partition |
| 6 | 3 | Each consumer can handle two partitions |

## Troubleshooting

- **`kafka-topics.sh: command not found`**: add Kafka's `bin/` directory to `PATH` or use the absolute path.
- **`Connection to node could not be established`**: start Kafka and verify `localhost:9092` is reachable.
- **`ClassNotFoundException`**: verify the Java package/class names and run `mvn clean package`.
- **Only one consumer receives messages**: confirm all three are active with the same `group.id`, that the topic has three partitions, and that records reach multiple partitions.
- **No messages received**: confirm the producer and consumer use the same topic, and consider `auto.offset.reset=earliest` for a new consumer group (this setting does not override existing committed offsets).
- **`Unknown option` or `No plugin found`**: make sure `exec-maven-plugin` is available in the Maven project or invoke it with its fully qualified plugin coordinates.

**Important:** These are scripts and illustrative logs for the Java classes described above; no Kafka broker or Java project has been executed as part of generating this guide.

# [README](./../../README.md)
