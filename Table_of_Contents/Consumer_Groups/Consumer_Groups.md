# Java Kafka Example — Consumer Groups
This example demonstrates how to use **Apache Kafka Consumer Groups in Java** to distribute message processing across multiple consumers.

A Kafka Consumer Group allows multiple consumer instances to work together to process messages from a Kafka topic.

Technologies used:
- Java 17+
- Apache Kafka (localhost:9092)
- Maven
- Kafka Producer and Consumer APIs
- Topic: group-topic
- Consumer Group: order-processing-group


## 1. Kafka Consumer Group Architecture

<img src="Consumer_Groups_media/media/image1.png" style="width:8.0in;height:6.0in" />


Each partition is assigned to only one consumer within a consumer group at a time. With three partitions and three active consumers, Kafka can assign one partition to each consumer.

## 2. Maven Project Structure
<img src="Consumer_Groups_media/media/image2.png" style="width:8.0in;height:6.0in" />


## 3. Maven Dependencies — pom.xml

```xml
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         https://maven.apache.org/xsd/maven-4.0.0.xsd">

    <modelVersion>4.0.0</modelVersion>

    <groupId>com.example</groupId>
    <artifactId>kafka-consumer-group-example</artifactId>
    <version>1.0-SNAPSHOT</version>

    <properties>
        <maven.compiler.release>17</maven.compiler.release>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>kafka-clients</artifactId>
            <version>4.1.1</version>
        </dependency>
    </dependencies>

    <build>
        <plugins>
            <plugin>
                <groupId>org.codehaus.mojo</groupId>
                <artifactId>exec-maven-plugin</artifactId>
                <version>3.5.1</version>
            </plugin>
        </plugins>
    </build>

</project>
```


## 4. Kafka Producer — GroupProducer.java
The producer sends 30 messages to group-topic. Kafka distributes messages across three partitions based on the message keys.

```java
package com.example.kafka.producer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class GroupProducer {

    public static void main(String[] args) throws Exception {

        String topic = "group-topic";

        Properties props = new Properties();

        props.put(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                "localhost:9092"
        );

        props.put(
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName()
        );

        props.put(
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName()
        );

        props.put(
                ProducerConfig.ACKS_CONFIG,
                "all"
        );

        try (KafkaProducer<String, String> producer =
                     new KafkaProducer<>(props)) {

            for (int i = 1; i <= 30; i++) {

                String key = "order-" + i;
                String value = "Order message " + i;

                ProducerRecord<String, String> record =
                        new ProducerRecord<>(
                                topic,
                                key,
                                value
                        );

                var metadata = producer.send(record).get();

                System.out.println(
                        "Sent: " + value +
                        " | Partition: " + metadata.partition()
                );
            }
        }

        System.out.println("All messages sent.");
    }
}
```


**Producer explanation**
The producer creates 30 messages, each with a unique key.

```
String key = "order-" + i;
String value = "Order message " + i;
```


Kafka's default partitioner uses the key to determine which partition receives the message. Different keys may map to the same partition.

## 5. Kafka Consumer — GroupConsumer.java
The following Java application can run in multiple terminals. Each instance joins the same Kafka Consumer Group.

```java
package com.example.kafka.consumer;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class GroupConsumer {

    public static void main(String[] args) {

        String consumerName =
                args.length > 0 ? args[0] : "Consumer-1";

        String topic = "group-topic";

        Properties props = new Properties();

        props.put(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                "localhost:9092"
        );

        props.put(
                ConsumerConfig.GROUP_ID_CONFIG,
                "order-processing-group"
        );

        props.put(
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName()
        );

        props.put(
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName()
        );

        props.put(
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "earliest"
        );

        try (KafkaConsumer<String, String> consumer =
                     new KafkaConsumer<>(props)) {

            consumer.subscribe(
                    Collections.singletonList(topic)
            );

            System.out.println(
                    consumerName + " started..."
            );

            while (true) {

                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {

                    System.out.println(
                            consumerName +
                            " | Partition: " + record.partition() +
                            " | Offset: " + record.offset() +
                            " | Key: " + record.key() +
                            " | Value: " + record.value()
                    );
                }
            }
        }
    }
}

```

Important Consumer Group configuration

| Property | Purpose |
|----------|---------|
| `bootstrap.servers` | Specifies the Kafka broker connection address, such as `localhost:9092`. |
| `group.id` | Identifies the consumer group to which a Kafka consumer belongs. |
| `key.deserializer` | Converts Kafka message keys from bytes into Java strings. |
| `value.deserializer` | Converts Kafka message values from bytes into Java strings. |
| `auto.offset.reset` | Determines the starting offset when no valid committed offset exists. |
| `enable.auto.commit` | Controls automatic offset commits. Enabled by default (`true`). |

- **Consumer Group ID:** Every consumer instance must use the same `group.id` to participate in the same consumer group.
- **Partition Assignment:** Kafka automatically distributes topic partitions among consumers within the same group.
- **Offset Management:** Kafka tracks committed offsets to determine where consumers resume processing.
- **Automatic Offset Commit:** When `enable.auto.commit=true`, Kafka periodically commits consumer offsets automatically.
- **Offset Reset:** The `auto.offset.reset` property supports values such as `earliest`, `latest`, and `none`.

Important: Every consumer instance must use the same group.id to participate in the same consumer group.

## 6. Run the Kafka Consumer Group Example

**Step 1 — Create the Kafka topic**
```bash
bin/kafka-topics.sh \
  --create \
  --topic group-topic \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

**Step 2 — Build the project**

From the Maven project directory:
```bash
mvn clean compile
```


**Step 3 — Start Consumer 1**
Open terminal 1:
```bash
mvn exec:java \
  -Dexec.mainClass=com.example.kafka.consumer.GroupConsumer \
  -Dexec.args="Consumer-1"
```

**Step 4 — Start Consumer 2**
Open terminal 2:
```bash
mvn exec:java \
  -Dexec.mainClass=com.example.kafka.consumer.GroupConsumer \
  -Dexec.args="Consumer-2"
```

**Step 5 — Start Consumer 3**
Open terminal 3:
```bash
mvn exec:java \
  -Dexec.mainClass=com.example.kafka.consumer.GroupConsumer \
  -Dexec.args="Consumer-3"
```

Wait for all three consumers to join the group and receive partition assignments.

**Step 6 — Run the producer**
```bash
Open terminal 4:
mvn exec:java \
  -Dexec.mainClass=com.example.kafka.producer.GroupProducer
```

**7. Expected Output**
The following is an illustrative example of the output. Actual partition assignments and message distribution may vary.
Terminal 1 — Consumer-1
Partition 0

```
Consumer-1 started...
Consumer-1 | Partition: 0 | Offset: 0 | Key: order-2 | Value: Order message 2
Consumer-1 | Partition: 0 | Offset: 1 | Key: order-5 | Value: Order message 5
```


Terminal 2 — Consumer-2
Partition 1

```
Consumer-2 started...
Consumer-2 | Partition: 1 | Offset: 0 | Key: order-1 | Value: Order message 1
Consumer-2 | Partition: 1 | Offset: 1 | Key: order-4 | Value: Order message 4
```

Terminal 3 — Consumer-3
Partition 2

```
Consumer-3 started...
Consumer-3 | Partition: 2 | Offset: 0 | Key: order-3 | Value: Order message 3
Consumer-3 | Partition: 2 | Offset: 1 | Key: order-6 | Value: Order message 6
```



8. Verify Consumer Group Status
Kafka provides CLI commands to inspect consumer groups.

```bash
List consumer groups:
bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --list
```

Describe the consumer group:
```bash
bin/kafka-consumer-groups.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --group order-processing-group
```

Example output:
```
GROUP                  TOPIC        PARTITION  CURRENT-OFFSET  LOG-END-OFFSET  LAG
order-processing-group group-topic  0          10              10              0
order-processing-group group-topic  1          12              12              0
order-processing-group group-topic  2          8               8               0
```

LAG = 0 indicates that the committed offsets have caught up to the log-end offsets at the time of inspection.
 ## 9. Consumer Groups and Partitions
The number of partitions determines the maximum number of actively consuming members within a group for a single topic using normal partition assignment.


## Kafka Consumer Groups and Partition Distribution

| Partitions | Consumers | Result |
|------------|-----------|--------|
| 3 | 1 | One consumer processes all three partitions. |
| 3 | 2 | Partitions are divided between two consumers. |
| 3 | 3 | Each consumer processes one partition. |
| 3 | 4 | One consumer remains idle. |
| 6 | 3 | Each consumer can process two partitions. |


What happens if a consumer stops?
When a consumer fails or leaves the group, Kafka reassigns its partitions to the remaining consumers through a process called rebalancing.

For example, with three partitions and three consumers, if Consumer-3 stops, its partition is reassigned to Consumer-1 or Consumer-2.
## 10. Summary — Important Kafka Consumer Group Classes
| Class | Purpose |
|-------|---------|
| `KafkaProducer` | Sends messages to Kafka topics. |
| `ProducerRecord` | Represents a Kafka message with topic, key, and value. |
| `KafkaConsumer` | Receives messages from Kafka topics. |
| `ConsumerRecords` | Holds messages returned by a consumer poll operation. |
| `ConsumerRecord` | Represents an individual consumed Kafka message. |
| `ConsumerConfig` | Defines consumer configuration properties. |
| `StringSerializer` | Converts Java strings into bytes for Kafka. |
| `StringDeserializer` | Converts Kafka message bytes into Java strings. |


Key takeaway: Kafka Consumer Groups enable horizontal scaling by distributing topic partitions across multiple consumers. This increases processing capacity while ensuring each partition is assigned to only one consumer within the same group at a time.

For production applications, also consider manual offset management, retry handling, dead-letter topics, and graceful shutdown to avoid message loss or unintended duplicate processing.

# [README](./../../README.md)
