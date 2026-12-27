# Apache Kafka Streams — Java Example

**Goal:** Transform, filter, and aggregate event streams using Kafka Streams and Java.

This example reads orders from `orders-input`, normalizes their category names, filters out orders with nonpositive amounts, writes valid orders to `orders-valid`, and aggregates total sales by category into `sales-by-category`.

## Requirements

- Java 17+
- Apache Maven 3.9+
- Apache Kafka broker running at `localhost:9092` (Kafka 4.x with KRaft is suitable)

## Project Structure

<img src="Kafk_Streams_media/media/image1.png" style="width:8.0in;height:6.0in" />

## 1. Maven Configuration (`pom.xml`)

```xml
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <groupId>com.example</groupId>
    <artifactId>kafka-streams-example</artifactId>
    <version>1.0-SNAPSHOT</version>
    <properties>
        <maven.compiler.release>17</maven.compiler.release>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
        <kafka.version>4.0.1</kafka.version>
    </properties>
    <dependencies>
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>kafka-streams</artifactId>
            <version>${kafka.version}</version>
        </dependency>
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>kafka-clients</artifactId>
            <version>${kafka.version}</version>
        </dependency>
        <dependency>
            <groupId>org.slf4j</groupId>
            <artifactId>slf4j-simple</artifactId>
            <version>2.0.16</version>
        </dependency>
    </dependencies>
    <build>
        <plugins>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-compiler-plugin</artifactId>
                <version>3.13.0</version>
            </plugin>
            <plugin>
                <groupId>org.codehaus.mojo</groupId>
                <artifactId>exec-maven-plugin</artifactId>
                <version>3.5.0</version>
            </plugin>
        </plugins>
    </build>
</project>
```

## 2. Producer (`OrderProducer.java`)

Each value has the format `category,amount`.

```java
package com.example.kafka;

import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

public class OrderProducer {
    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("acks", "all");

        String[] orders = {
            "Books,20.00", "Electronics,100.00", "books,30.00",
            "Electronics,-5.00", "Books,10.00"
        };

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (String order : orders) {
                producer.send(new ProducerRecord<>("orders-input", order)).get();
                System.out.println("Sent: " + order);
            }
        }
    }
}
```

## 3. Streams Application (`KafkaStreamsExample.java`)

```java
package com.example.kafka;

import java.math.BigDecimal;
import java.util.Locale;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.Produced;

public class KafkaStreamsExample {
    public static void main(String[] args) throws InterruptedException {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "orders-streams-demo-v1");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.StringSerde.class);
        props.put(StreamsConfig.NUM_STREAM_THREADS_CONFIG, 1);

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> orders = builder.stream(
            "orders-input", Consumed.with(Serdes.String(), Serdes.String()));

        // Transform: normalize category and amount.
        // Filter malformed messages and nonpositive amounts.
        KStream<String, String> validOrders = orders
            .filter((key, value) -> value != null && value.split(",", -1).length == 2)
            .mapValues(value -> {
                String[] fields = value.split(",", -1);
                try {
                    String category = fields[0].trim().toUpperCase(Locale.ROOT);
                    BigDecimal amount = new BigDecimal(fields[1].trim());
                    if (category.isEmpty() || amount.signum() <= 0) return null;
                    return category + "," + amount.toPlainString();
                } catch (NumberFormatException ex) {
                    return null;
                }
            })
            .filter((key, value) -> value != null);

        validOrders.to("orders-valid", Produced.with(Serdes.String(), Serdes.String()));

        // Aggregate: running total per category, using integer cents.
        // This demo assumes amounts have no more than two decimal places.
        validOrders
            .selectKey((key, value) -> value.split(",", 2)[0])
            .groupByKey(Grouped.with(Serdes.String(), Serdes.String()))
            .aggregate(
                () -> 0L,
                (category, value, total) -> {
                    BigDecimal amount = new BigDecimal(value.split(",", 2)[1]);
                    long cents = amount.movePointRight(2).longValueExact();
                    return Math.addExact(total, cents);
                },
                Materialized.with(Serdes.String(), Serdes.Long()))
            .toStream()
            .mapValues(totalCents -> BigDecimal.valueOf(totalCents, 2).toPlainString())
            .to("sales-by-category", Produced.with(Serdes.String(), Serdes.String()));

        KafkaStreams streams = new KafkaStreams(builder.build(), props);
        CountDownLatch latch = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close();
            latch.countDown();
        }));
        streams.setUncaughtExceptionHandler(exception -> {
            exception.printStackTrace();
            return org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse.SHUTDOWN_APPLICATION;
        });
        streams.start();
        System.out.println("Kafka Streams running. Press Ctrl+C to stop.");
        latch.await();
    }
}
```

> **Note:** This simplified tutorial discards malformed and invalid records. In production, route them to a dead-letter topic, monitor failures, and validate monetary precision before aggregation. The aggregate topic is a changelog of updated running totals, not one final result per key.

## 4. Create Topics

Run these commands from the Kafka installation directory (single-broker local setup):

```bash
bin/kafka-topics.sh --create --if-not-exists --topic orders-input --partitions 1 --replication-factor 1 --bootstrap-server localhost:9092
bin/kafka-topics.sh --create --if-not-exists --topic orders-valid --partitions 1 --replication-factor 1 --bootstrap-server localhost:9092
bin/kafka-topics.sh --create --if-not-exists --topic sales-by-category --partitions 1 --replication-factor 1 --config cleanup.policy=compact --bootstrap-server localhost:9092
```

For a **single-broker** Kafka Streams lab, configure the broker with `offsets.topic.replication.factor=1`, `transaction.state.log.replication.factor=1`, and `transaction.state.log.min.isr=1` if required by your Kafka setup. Also set `replication.factor=1` for Kafka Streams internal topics when the broker default exceeds one (add `props.put("replication.factor", 1);` to the application properties).

## 5. Build and Run

From the `kafka-streams-example` project directory:

**Terminal 1 — Start Kafka Streams:**

```bash
mvn clean compile
mvn exec:java -Dexec.mainClass=com.example.kafka.KafkaStreamsExample
```

**Terminal 2 — Produce sample orders:**

```bash
mvn exec:java -Dexec.mainClass=com.example.kafka.OrderProducer
```

**Terminal 3 — View valid transformed orders:**

```bash
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic orders-valid --from-beginning
```

**Terminal 4 — View running totals:**

```bash
bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic sales-by-category --from-beginning --property print.key=true --property key.separator=' -> '
```

> Run the consumer commands from the Kafka installation directory, or use the absolute path to `kafka-console-consumer.sh`. The Maven commands run from the project directory.

## 6. Expected Results

Valid transformed records (order may vary):

```text
BOOKS,20.00
ELECTRONICS,100.00
BOOKS,30.00
BOOKS,10.00
```

The negative Electronics order is filtered out. Running aggregate updates include:

```text
BOOKS -> 20.00
ELECTRONICS -> 100.00
BOOKS -> 50.00
BOOKS -> 60.00
```

Final totals for this sample: `BOOKS = 60.00`, `ELECTRONICS = 100.00`.

## 7. Kafka Streams Concepts

| Concept | Purpose |
|---|---|
| `StreamsBuilder` | Defines the processing topology |
| `KStream` | Represents an event stream |
| `filter()` | Keeps events matching a condition |
| `mapValues()` | Transforms message values |
| `selectKey()` | Assigns a grouping key |
| `groupByKey()` | Groups events by key |
| `aggregate()` | Maintains stateful running totals |
| `Materialized` | Defines state-store serialization |
| `to()` | Publishes results to an output topic |
| `KafkaStreams` | Runs the topology |

## 8. Processing Diagram

<img src="Kafk_Streams_media/media/image2.png" style="width:4.0in;height:7.0in" />

## 9. Production Considerations

- Use schema validation (Avro, Protobuf, or JSON Schema) instead of ad hoc CSV parsing.
- Send malformed records to a dead-letter topic rather than silently dropping them.
- Choose suitable partition counts and replication factors for your cluster.
- Set appropriate processing guarantees (such as `exactly_once_v2`) when needed.
- Observe state-store size, consumer lag, error rates, and processing latency.
- Use new application IDs or reset application state carefully when rerunning demonstrations; otherwise previously consumed input is not replayed automatically.
- Keep monetary amounts in fixed-precision units and guard against overflow.
