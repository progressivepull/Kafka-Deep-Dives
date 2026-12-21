# Multiple_Partitions

# Java Kafka Example: Multiple Partitions and Parallel Processing

This Maven project creates a Kafka topic with **3 partitions**, publishes messages, and runs **3 consumers in one consumer group** to process partitions concurrently.

## Prerequisites

- Java 17+
- Maven 3.9+
- Apache Kafka broker running at `localhost:9092`

This example demonstrates how to use Apache Kafka with Java to process messages in parallel using multiple partitions and multiple consumers in the same consumer group.
| Feature	| Description| 
|---------------|-------------------| 
| Topic	| multi-partition-topic| 
| Kafka broker	| localhost:9092| 
| Partitions	| 3| 
| Consumers	| 3| 
| Consumer group	| parallel-consumer-group| 
| Programming language	| Java| 
| Build tool	| Maven| 

## How multiple partitions work

<img src="Multiple_Partitions_media/media/image1.png" style="width:8.0in;height:6.0in" />


## Project structure

<img src="Multiple_Partitions_media/media/image2.png" style="width:9.0in;height:6.0in" />

## 1. pom.xml

```xml
<project xmlns="http://maven.apache.org/POM/4.0.0" xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
  <modelVersion>4.0.0</modelVersion>
  <groupId>com.example</groupId>
  <artifactId>kafka-multiple-partitions</artifactId>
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
        <groupId>org.apache.maven.plugins</groupId>
        <artifactId>exec-maven-plugin</artifactId>
        <version>3.5.1</version>
      </plugin>
    </plugins>
  </build>
</project>
```

## 2. TopicCreator.java

Creates `multi-partition-topic` with 3 partitions and replication factor 1 (local development only).

```java
package com.example.kafka;

import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;

public class TopicCreator {
    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");

        try (Admin admin = Admin.create(props)) {
            NewTopic topic = new NewTopic("multi-partition-topic", 3, (short) 1);
            try {
                admin.createTopics(Collections.singleton(topic)).all().get();
                System.out.println("Created topic with 3 partitions");
            } catch (ExecutionException e) {
                if (e.getCause() instanceof org.apache.kafka.common.errors.TopicExistsException) {
                    System.out.println("Topic already exists; check its partition count");
                } else {
                    throw e;
                }
            }
        }
    }
}
```

## 3. PartitionProducer.java

Uses explicit partition assignment for a predictable demonstration. In real applications, keys can be used to route related records consistently.

```java
package com.example.kafka;

import java.util.Properties;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

public class PartitionProducer {
    public static void main(String[] args) throws Exception {
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("acks", "all");

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 0; i < 15; i++) {
                int partition = i % 3;
                ProducerRecord<String, String> record = new ProducerRecord<>(
                    "multi-partition-topic", partition, "key-" + i, "Message " + i);
                RecordMetadata metadata = producer.send(record).get();
                System.out.printf("Sent %s to partition %d, offset %d%n",
                    record.value(), metadata.partition(), metadata.offset());
            }
        }
    }
}
```

## 4. PartitionConsumer.java

Run this class in **three separate terminals**. All instances use the same `group.id`. Kafka distributes the partitions across the active consumers.

```java
package com.example.kafka;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

public class PartitionConsumer {
    public static void main(String[] args) {
        String consumerName = args.length > 0 ? args[0] : "consumer";
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("group.id", "parallel-consumer-group");
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        props.put("auto.offset.reset", "earliest");
        props.put("enable.auto.commit", "true");

        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props)) {
            consumer.subscribe(Collections.singletonList("multi-partition-topic"));
            System.out.println(consumerName + " waiting for records...");
            while (!Thread.currentThread().isInterrupted()) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(1000));
                for (ConsumerRecord<String, String> record : records) {
                    System.out.printf("%s | partition=%d | offset=%d | key=%s | value=%s%n",
                        consumerName, record.partition(), record.offset(),
                        record.key(), record.value());
                }
            }
        }
    }
}
```

## 5. Build and run

Run these commands from the `kafka-multiple-partitions` project directory, with Kafka already running.

**Build:**

```bash
mvn clean compile
```

**Create the topic:**

```bash
mvn exec:java -Dexec.mainClass=com.example.kafka.TopicCreator
```

**Terminal 1 — consumer 1:**

```bash
mvn exec:java -Dexec.mainClass=com.example.kafka.PartitionConsumer -Dexec.args=consumer-1
```

**Terminal 2 — consumer 2:**

```bash
mvn exec:java -Dexec.mainClass=com.example.kafka.PartitionConsumer -Dexec.args=consumer-2
```

**Terminal 3 — consumer 3:**

```bash
mvn exec:java -Dexec.mainClass=com.example.kafka.PartitionConsumer -Dexec.args=consumer-3
```

**Terminal 4 — producer:**

```bash
mvn exec:java -Dexec.mainClass=com.example.kafka.PartitionProducer
```

Stop consumers using Ctrl+C. Wait for all three consumers to join the group before starting the producer for a clear demonstration.

## 6. Example output

Partition assignments vary by Kafka's group coordinator; the following is illustrative, not guaranteed.

```text
consumer-1 | partition=0 | offset=0 | key=key-0 | value=Message 0
consumer-2 | partition=1 | offset=0 | key=key-1 | value=Message 1
consumer-3 | partition=2 | offset=0 | key=key-2 | value=Message 2
```

## 7. Partition/consumer behavior

| Partitions | Consumers in one group | Result |
|---|---|---|
| 3 | 1 | One consumer handles all three partitions |
| 3 | 2 | Partitions are divided between two consumers |
| 3 | 3 | Each consumer can handle one partition |
| 3 | 4 | One consumer is idle |
| 6 | 3 | Each consumer can handle two partitions |

**Important:** Parallelism is across consumer instances and assigned partitions, not across threads inside this single-threaded consumer class. A partition is assigned to only one consumer within the same group at a time, and records are processed in partition order by this example. Consumer groups can rebalance when members join or leave. `auto.offset.reset=earliest` only applies when the group has no valid committed offset; for a fresh replay, use a new group ID. Automatic offset commits are simple for learning but may cause duplicate processing after failures; production systems need appropriate error handling, offset management, and shutdown handling.

# [README](./../../README.md)
