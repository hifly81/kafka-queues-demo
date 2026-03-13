
# Kafka Queues vs Classic Consumers Demo

This project compares **classic Kafka consumers** with **Queues for Kafka (KafkaShareConsumer)** on the same topic.  
It produces **100,000 records** to a **2‑partition** topic and measures how long it takes each approach to see the **first** and **last** record.

---

## 1. Prerequisites

- Java **17** (or compatible)
- Maven **3.x**
- A running **Confluent Platform / Kafka** cluster with:
    - Topic creation rights
- **Queues for Kafka enabled** on the brokers (Confluent Platform 8.1+ / Kafka 4.1+):

```bash
bin/kafka-features.sh --bootstrap-server localhost:9092 \
  upgrade --feature share.version=1
```

- A Kafka topic with **2 partitions**:

```bash
bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --topic queues-demo-topic \
  --partitions 2 --replication-factor 3
```

---

## 2. Project Structure

Main classes:

- `DemoConfig` – shared constants (bootstrap server, topic, headers, record count).
- `HeaderUtil` – helper to read START / END / DATA headers from records.
- `DemoProducer` – produces n records with START and END markers.
- `ClassicScenario` – two **classic consumers** in the same consumer group.
- `QueueScenario` – eight **KafkaShareConsumer** instances in the same **share group**.
- `CompareResults` – reads the summary logs and reports which scenario was faster.

The JAR is built as a **fat JAR** using the Maven Shade plugin.

---

## 3. Build Instructions

From the project root:

```bash
mvn clean package
```

This produces:

```text
target/queues-demo-1.0.0.jar
```

---

## 4. What the Demo Does

File **_demo.properties_** contains the various kafka properties; in addition you have to specify:
- bootstrap.servers
- num.records: → number of messages to be sent
- topic: → topic to send and read messages
- num.consumers: → number of consumer instances to run
- num.sharedConsumers: → number of shared consumer instances to run


### 4.1 Producer: n records, START/END markers

`DemoProducer` sends **n** messages (configurable, default 10000) to `queues-demo-topic` with:

- A header `demo-type` set to:
    - `START` for the very first record
    - `DATA` for all intermediate records
    - `END` for the very last record
- Round‑robin partitioning across the **2 partitions** via `RoundRobinPartitioner`.

Run:

```bash
java -cp target/queues-demo-1.0.0.jar \
  com.example.queuesdemo.DemoProducer demo.properties
```

This creates a clean, bounded dataset you can replay as needed.

---

### 4.2 ClassicScenario: n classic consumers, 1 group

`ClassicScenario` starts **n (default 2) standard `KafkaConsumer` instances** in the same consumer group (`classic-group`).

Each consumer:

- Subscribes to `queues-demo-topic`.
- Reads headers to detect:
    - The **START** record.
    - The **END** record.
- Logs the **timestamp, partition, and offset** of the first START and first END it sees.
- Uses `AUTO_OFFSET_RESET=earliest` to consume from the beginning.

A shared `AtomicLong` pair (`firstTs`, `lastTs`) tracks:

- `firstTs` – first time any consumer sees the START marker.
- `lastTs` – first time any consumer sees the END marker.

When both timestamps are set, the scenario stops and writes `classic-summary.log`:

```text
Classic scenario: start=epoch_ms; end=epoch_ms; durationMs=diff;
```

Run:

```bash
java -cp target/queues-demo-1.0.0.jar \
  com.example.queuesdemo.ClassicScenario demo.properties
```

This simulates a typical **partition‑bound** consumer group with 2 members and 2 partitions.

---

### 4.3 QueueScenario: KafkaShareConsumers, 1 share group

`QueueScenario` starts **n (default 8) `KafkaShareConsumer` instances** in the same **share group** (`queue-share-group`).

Each share consumer:

- Uses `share.acknowledgement.mode=explicit`.
- Subscribes to the same `queues-demo-topic`.
- Reads headers to detect START and END markers.
- Calls `acknowledge(record, AcknowledgeType.ACCEPT)` for every record, so:
    - Each record is acquired, processed, and explicitly acknowledged.
- Logs the **timestamp, partition, and offset** of the first START and first END it sees.

Again, a shared `firstTs` / `lastTs` pair is used to compute:

```text
Queue scenario: start=epoch_ms; end=&lt;epoch_ms; durationMs=diff;
```

Run:

```bash
kafka-configs.sh \
--bootstrap-server localhost:9092 \
--entity-type groups \
--entity-name queue-share-group \
--alter \
--add-config share.auto.offset.reset=earliest
```

Only if queue-share-group already exists, run:
```bash
bin/kafka-share-groups.sh \
--bootstrap-server localhost:9092 \
--group queue-share-group \
--topic queues-demo-topic \
--reset-offsets --to-earliest --execute
```

```bash
java -cp target/queues-demo-1.0.0.jar \
  com.example.queuesdemo.QueueScenario demo.properties
```

This scenario demonstrates **Queues for Kafka** semantics with **cooperative consumption** and per‑record acknowledgements, even when the number of consumers can exceed the number of partitions.

---

## 5. Comparing Classic vs Queues for Kafka

After running both scenarios, you will have:

- `classic-summary.log`
- `queue-summary.log`

`CompareResults` parses the last line of each summary file and compares the durations:

```bash
java -cp target/queues-demo-1.0.0.jar \
  com.example.queuesdemo.CompareResults
```

Sample output:

```text
Classic duration: 1234 ms
Queue   duration: 987 ms
Winner: Kafka Queue (share consumers, faster).
```

This tells you **which approach drained the same workload faster**:

- Classic: parallelism bounded by **number of partitions**.
- Queues for Kafka: additional flexibility; you can scale share consumers more freely and let the share‑partition leaders distribute work across them using record‑level locks and acknowledgements.

---

## 6. Notes and Tips

- You can **rerun the producer** to reset the dataset before each test run.
- For more concurrency, you can increase:
    - Number of classic consumers (still bounded by partitions).
    - Number of share consumers in the share group (allows parallelism beyond partition count).
- You can inspect the per‑consumer logs:
    - `classic-consumer-0.log`, `classic-consumer-1.log`
    - `queue-consumer-0.log`, `queue-consumer-1.log`
