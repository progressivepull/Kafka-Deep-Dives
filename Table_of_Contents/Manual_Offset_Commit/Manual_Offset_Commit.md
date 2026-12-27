# Kafka Java Example: Manual Offset Commit

## Purpose

**Manual Offset Commit** lets a Kafka consumer control **when consumed offsets are committed**. This is useful when an application should commit an offset only after it has successfully processed the corresponding records.

| Example | Description |
|---|---|
| Manual Offset Commit | Control when consumed offsets are committed |

## Project Structure

<img src="Manual_Offset_Commit_media/media/image1.png" style="width:6.0in;height:6.0in" />

<img src="Manual_Offset_Commit_media/media/image2.png" style="width:6.0in;height:6.0in" />

## 1. Maven Configuration (`pom.xml`)

```xml
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <groupId>com.example</groupId>
    <artifactId>kafka-manual-offset-commit</artifactId>
    <version>1.0-SNAPSHOT</version>
    <properties>
        <maven.compiler.release>17</maven.compiler.release>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    </properties>
    <dependencies>
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>kafka-clients</artifactId>
            <version>4.0.0</version>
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

> Kafka broker and client versions need not match exactly. This example uses the Kafka 4.0.0 Java client and a broker at `localhost:9092`.

## 2. Producer (`ManualCommitProducer.java`)

```java
package com.example.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;
import java.util.Properties;

public class ManualCommitProducer {
    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("acks", "all");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= 10; i++) {
                String message = "Message " + i;
                producer.send(new ProducerRecord<>("manual-commit-topic", "key-" + i, message)).get();
                System.out.println("Sent: " + message);
            }
        }
    }
}
```

## 3. Consumer (`ManualCommitConsumer.java`)

```java
package com.example.kafka;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class ManualCommitConsumer {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("group.id", "manual-commit-group");
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", "false");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList("manual-commit-topic"));

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofSeconds(1));
                if (records.isEmpty()) {
                    continue;
                }

                // Process every record in this poll before committing.
                for (ConsumerRecord<String, String> record : records) {
                    processRecord(record);
                }

                // Only reached if all processing in the batch succeeded.
                consumer.commitSync();
                System.out.println("Offsets committed after successful batch processing.");
            }
        }
    }

    private static void processRecord(ConsumerRecord<String, String> record) {
        System.out.printf("Processing topic=%s partition=%d offset=%d key=%s value=%s%n",
                record.topic(), record.partition(), record.offset(), record.key(), record.value());
        // Put business logic here. Throw an exception if processing fails.
    }
}
```

## 4. Build and Run

**Prerequisites:** Java 17+, Maven, and a running Kafka broker at `localhost:9092`.

Create the topic (from your Kafka installation directory):

```bash
bin/kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic manual-commit-topic \
  --partitions 3 --replication-factor 1
```

Build the Maven project:

```bash
mvn clean compile
```

Start the consumer in terminal 1:

```bash
mvn exec:java -Dexec.mainClass=com.example.kafka.ManualCommitConsumer
```

Run the producer in terminal 2:

```bash
mvn exec:java -Dexec.mainClass=com.example.kafka.ManualCommitProducer
```

Inspect the consumer group offsets:

```bash
bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --describe --group manual-commit-group
```

## 5. Key Consumer Settings

| Property | Value | Purpose |
|---|---|---|
| `bootstrap.servers` | `localhost:9092` | Connect to Kafka |
| `group.id` | `manual-commit-group` | Identify the consumer group |
| `enable.auto.commit` | `false` | Disable automatic offset commits |
| `auto.offset.reset` | `earliest` | Start at earliest offset if the group has no committed offset |
| `commitSync()` | Called after processing | Synchronously commit consumed positions |

## 6. Processing Flow

<img src="Manual_Offset_Commit_media/media/image3.png" style="width:6.0in;height:6.0in" />

## 7. Important Notes

- `enable.auto.commit=false` prevents Kafka from committing offsets automatically.
- `commitSync()` commits the consumer's current positions for assigned partitions; in this example it runs **only after all records returned by the poll are processed successfully**.
- If processing fails before the commit, the offsets are not committed by this code. After restart or reassignment, uncommitted records may be processed again.
- **Manual commits do not guarantee exactly-once processing.** This pattern generally provides at-least-once processing when records are successfully processed before offsets are committed. Make side effects idempotent to handle duplicates.
- In a production application, handle processing errors, commit failures, shutdown, and rebalances deliberately. Avoid blindly skipping failed records.
- `auto.offset.reset=earliest` is used only when no valid committed offset is available; it does not force replay of previously committed messages.

## 8. Manual vs. Automatic Offset Commit

| Feature | Automatic Commit | Manual Commit |
|---|---|---|
| Setting | `enable.auto.commit=true` | `enable.auto.commit=false` |
| Commit timing | Periodic, client-managed | Application-controlled |
| Processing coordination | Limited | Commit after successful processing |
| Main risk | Offsets can advance before work is safely completed | Duplicates if work succeeds but commit fails |

**Summary:** Manual offset commits let a Java Kafka consumer decide when progress is recorded. Process the records first, then commit the offsets.
