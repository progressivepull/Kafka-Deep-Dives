# Java Kafka Example: Producer with Message Keys
## 1. Overview
A **Kafka Producer with Message Keys** sends messages to an Apache Kafka topic using a key-value pair. Kafka uses the message key to determine which partition receives the message.

**Key concept:** Messages with the same key are generally routed to the same partition when the topic's partition count and partitioning configuration remain unchanged.
## 2. Kafka Producer Architecture

<img src="Producer_with_Message_Keys_media/media/image1.png" style="width:6.0in;height:6.0in" />

## 3. Maven Dependency (pom.xml)
For an Apache Kafka 4.4.0 environment, use the corresponding Kafka client dependency.

```xml
<dependency>
    <groupId>org.apache.kafka</groupId>
    <artifactId>kafka-clients</artifactId>
    <version>4.4.0</version>
</dependency>
```


## 4. Java Code — KeyProducer.java
Create the file:

src/main/java/com/example/kafka/producer/KeyProducer.java

```java
package com.example.kafka.producer;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class KeyProducer {

    public static void main(String[] args) {

        String bootstrapServers = "localhost:9092";
        String topic = "customer-orders";

        Properties props = new Properties();

        props.put(
            ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
            bootstrapServers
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

            for (int i = 1; i <= 10; i++) {

                String key = "customer-" + (i % 3);
                String value = "Order number " + i;

                ProducerRecord<String, String> record =
                    new ProducerRecord<>(topic, key, value);

                producer.send(record, (metadata, exception) -> {

                    if (exception == null) {
                        System.out.printf(
                            "Key=%s | Value=%s | Partition=%d | Offset=%d%n",
                            key,
                            value,
                            metadata.partition(),
                            metadata.offset()
                        );
                    } else {
                        System.err.println(
                            "Error sending message: "
                            + exception.getMessage()
                        );
                    }
                });
            }

            producer.flush();
        }
    }
}
```


## 5. Create Kafka Topic
Start your Kafka broker on localhost:9092, then create a topic with three partitions.

```bash
bin/kafka-topics.sh \
  --create \
  --topic customer-orders \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

Verify the topic:

```bash
bin/kafka-topics.sh \
  --describe \
  --topic customer-orders \
  --bootstrap-server localhost:9092
```

## 6. Example Output
The following is illustrative; actual partition assignments and callback output order may differ.

```
Key=customer-1 | Value=Order number 1 | Partition=2 | Offset=0
Key=customer-2 | Value=Order number 2 | Partition=0 | Offset=0
Key=customer-0 | Value=Order number 3 | Partition=1 | Offset=0
Key=customer-1 | Value=Order number 4 | Partition=2 | Offset=1
Key=customer-2 | Value=Order number 5 | Partition=0 | Offset=1
Key=customer-0 | Value=Order number 6 | Partition=1 | Offset=1
```

Notice that messages with the same key are assigned to the same partition in this example.

## 7. Explanation of Important Java Statements
Create the message key

```java
String key = "customer-" + (i % 3);
```

This generates three repeating keys: customer-0, customer-1, and customer-2.

Create a Kafka record with a key

```java
ProducerRecord<String, String> record =
    new ProducerRecord<>(topic, key, value);
```

The ProducerRecord contains the topic, message key, and message value.

Send the record asynchronously

```java
producer.send(record, (metadata, exception) -> {
    // Handle success or failure
});
```

Kafka sends the record asynchronously and calls the callback when the send completes or fails.

Get the assigned partition

```java
metadata.partition()
```

Returns the partition to which Kafka wrote the message.
## 8. Kafka Message Keys: Important Concepts

| Concept	           | Explanation                                                                    |
|----------------------|--------------------------------------------------------------------------------|
| Message Key          | Identifies a message's routing key                                             |
| Partition Assignment | Kafka hashes the serialized key to select a partition by default               |
| Same Key             | Normally routes to the same partition                                          |
| Ordering	           | Kafka preserves record order within a partition                                |
| Null Key	           | Kafka selects a partition using its keyless-record partitioning behavior       |
| Partition Count      | Changing the partition count can change key-to-partition mappings              |

## 9. Real-World Use Cases
- **Banking:** Use accountId to keep account transactions in the same partition.
- **E-commerce:** Use customerId to group a customer's orders.
- **Inventory:** Use productId to route updates for the same product consistently.
- **Event processing:** Use deviceId to maintain event ordering for each device.

**Summary:** Kafka message keys are important when you need consistent partition routing and per-key message ordering. They are particularly useful in applications that process customer orders, transactions, and event streams.

# [README](./../../README.md)