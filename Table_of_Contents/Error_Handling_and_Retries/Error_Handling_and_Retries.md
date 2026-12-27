# Kafka Java Example: Error Handling and Retries

**Goal:** Handle temporary failures while consuming Kafka messages, retry processing with exponential backoff, and commit offsets only after successful processing.

## Project Structure

<img src="Error_Handling_and_Retries/media/image1.png" style="width:6.0in;height:6.0in" />

<img src="Error_Handling_and_Retries/media/image2.png" style="width:6.0in;height:6.0in" />


## Prerequisites

- Java 17 or later
- Maven 3.9 or later
- Apache Kafka broker running at `localhost:9092`
- Kafka topic named `retry-demo` (created below)

## 1. Maven Configuration (`pom.xml`)

```xml
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <groupId>com.example</groupId>
    <artifactId>kafka-error-handling-retries</artifactId>
    <version>1.0.0</version>
    <properties>
        <maven.compiler.release>17</maven.compiler.release>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    </properties>
    <dependencies>
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>kafka-clients</artifactId>
            <version>3.9.1</version>
        </dependency>
    </dependencies>
    <build>
        <plugins>
            <plugin>
                <groupId>org.codehaus.mojo</groupId>
                <artifactId>exec-maven-plugin</artifactId>
                <version>3.5.0</version>
            </plugin>
        </plugins>
    </build>
</project>
```

## 2. Producer (`RetryProducer.java`)

```java
package com.example.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class RetryProducer {
    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("acks", "all");
        props.put("enable.idempotence", "true");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (String message : new String[] {"order-1", "temporary-failure", "order-2"}) {
                producer.send(new ProducerRecord<>("retry-demo", message),
                    (metadata, error) -> {
                        if (error != null) {
                            System.err.println("Send failed for " + message + ": " + error);
                        } else {
                            System.out.printf("Sent %s to partition %d offset %d%n",
                                message, metadata.partition(), metadata.offset());
                        }
                    });
            }
            producer.flush();
        }
    }
}
```

## 3. Consumer (`RetryConsumer.java`)

The sample deliberately fails **twice** for `temporary-failure`, then succeeds. A maximum of three attempts is allowed. If attempts are exhausted, the consumer stops without committing the failed record, so it can be retried after restart. This is a **single-partition demo** to keep offset handling simple.

```java
package com.example.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;

public class RetryConsumer {
    private static final int MAX_ATTEMPTS = 3;
    private static final long INITIAL_BACKOFF_MS = 500;

    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "retry-demo-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList("retry-demo"));

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                for (ConsumerRecord<String, String> record : records) {
                    processWithRetry(record);

                    // Commit the next offset ONLY after this record succeeds.
                    TopicPartition partition = new TopicPartition(record.topic(), record.partition());
                    consumer.commitSync(Map.of(partition,
                        new org.apache.kafka.clients.consumer.OffsetAndMetadata(record.offset() + 1)));
                    System.out.printf("Committed offset %d%n", record.offset() + 1);
                }
            }
        } catch (Exception e) {
            System.err.println("Consumer stopped; failed record was not committed: " + e.getMessage());
            System.exit(1);
        }
    }

    private static void processWithRetry(ConsumerRecord<String, String> record)
            throws InterruptedException {
        for (int attempt = 1; attempt <= MAX_ATTEMPTS; attempt++) {
            try {
                process(record.value(), attempt);
                System.out.printf("Processed %s on attempt %d%n", record.value(), attempt);
                return;
            } catch (TransientProcessingException e) {
                System.err.printf("Temporary failure for %s, attempt %d/%d: %s%n",
                    record.value(), attempt, MAX_ATTEMPTS, e.getMessage());
                if (attempt == MAX_ATTEMPTS) {
                    throw new IllegalStateException("Retries exhausted for " + record.value(), e);
                }
                Thread.sleep(INITIAL_BACKOFF_MS * (1L << (attempt - 1)));
            }
        }
    }

    private static void process(String value, int attempt) {
        // Demo only: simulate a transient downstream outage on the first two attempts.
        if ("temporary-failure".equals(value) && attempt < 3) {
            throw new TransientProcessingException("Simulated service unavailable");
        }
        System.out.println("Business logic completed: " + value);
    }

    private static class TransientProcessingException extends RuntimeException {
        TransientProcessingException(String message) { super(message); }
    }
}
```

## 4. Create the Kafka Topic

Run from your Kafka installation directory (adjust the executable path if necessary):

```bash
bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic retry-demo --partitions 1 --replication-factor 1
```

## 5. Build and Run

From the `kafka-error-handling-retries` project directory:

```bash
mvn clean compile
mvn exec:java -Dexec.mainClass=com.example.kafka.RetryProducer
mvn exec:java -Dexec.mainClass=com.example.kafka.RetryConsumer
```

Stop the continuously running consumer with `Ctrl+C`.

## 6. Expected Output (Simplified)

```text
Business logic completed: order-1
Processed order-1 on attempt 1
Committed offset 1
Temporary failure for temporary-failure, attempt 1/3
Temporary failure for temporary-failure, attempt 2/3
Business logic completed: temporary-failure
Processed temporary-failure on attempt 3
Committed offset 2
Business logic completed: order-2
Processed order-2 on attempt 1
Committed offset 3
```

## 7. Error Handling Workflow

<img src="Error_Handling_and_Retries/media/image3.png" style="width:6.0in;height:6.0in" />



## 8. Important Configuration

| Property / Setting | Purpose |
| --- | --- |
| `enable.auto.commit=false` | Prevents offsets from being committed before processing completes. |
| `commitSync()` | Synchronously commits a processed record's next offset. |
| `MAX_ATTEMPTS=3` | Limits retries per record. |
| `INITIAL_BACKOFF_MS=500` | Starts retry delays at 500 ms; next delay is 1,000 ms. |
| `auto.offset.reset=earliest` | Reads from the beginning only when no valid committed offset exists. |
| `group.id=retry-demo-group` | Tracks committed offsets for this consumer group. |

## 9. Production Considerations

- **At-least-once delivery:** If processing succeeds but committing fails, a record may be processed again. Make downstream operations idempotent.
- **Poison messages:** Permanent errors should not be retried indefinitely. Consider a dead-letter topic (DLT) with error details and a documented recovery procedure.
- **Long backoffs:** `Thread.sleep()` blocks the consumer thread. Long waits can cause consumer-group rebalances due to `max.poll.interval.ms`; consider nonblocking retries, pause/resume with polling, or dedicated retry topics.
- **Multiple partitions:** This example uses one partition. In a multi-partition consumer, track successful offsets separately for each partition, and handle rebalances carefully.
- **Commit errors:** Commit failures need explicit operational handling and monitoring.
- **Interruption:** In production, restore the thread's interrupted flag and shut down cleanly rather than treating interruption as a normal retry.
- **Producer failures:** The example uses asynchronous send callbacks; for production, collect callback failures and fail the sending workflow appropriately.

## Summary

**Error handling and retries** protect Kafka applications from temporary downstream failures. Retry only transient errors, use bounded exponential backoff, and commit consumed offsets only after processing succeeds. This example is intentionally small and demonstrates a single-partition, at-least-once workflow.
