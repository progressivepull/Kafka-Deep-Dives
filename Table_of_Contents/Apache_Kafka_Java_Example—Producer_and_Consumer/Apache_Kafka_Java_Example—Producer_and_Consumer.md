# Apache Kafka Java Example — Producer and Consumer
This example demonstrates how to create a Kafka Producer and Consumer using Java, connecting to a local Apache Kafka broker at localhost:9092.

The project uses Java 17+, Maven, and the Apache Kafka Java client.
## 1. Project structure

<img src="Apache_Kafka_Java_Example—Producer_and_Consumer_media/media/image1.png" style="width:6.0in;height:5.0in" />

## 2. Maven configuration — pom.xml
The following Maven configuration includes the Kafka client dependency and Java compiler settings.

```xml

<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         https://maven.apache.org/xsd/maven-4.0.0.xsd">

    <modelVersion>4.0.0</modelVersion>

    <groupId>com.example</groupId>
    <artifactId>kafka-java-example</artifactId>
    <version>1.0-SNAPSHOT</version>

    <properties>
        <maven.compiler.release>17</maven.compiler.release>
        <project.build.sourceEncoding>UTF-8</project.build.sourceEncoding>
		<kafka.version>4.4.0</kafka.version>
    </properties>

    <dependencies>
        <dependency>
            <groupId>org.apache.kafka</groupId>
            <artifactId>kafka-clients</artifactId>
            <version>${kafka.version}</version>
        </dependency>
    </dependencies>
	
	<build>
        <plugins>
            <plugin>
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-compiler-plugin</artifactId>
                <version>3.14.1</version>
            </plugin>

            <plugin>
                <groupId>org.codehaus.mojo</groupId>
                <artifactId>exec-maven-plugin</artifactId>
                <version>3.5.1</version>
            </plugin>
        </plugins>
    </build>

</project>
```

## 3. Kafka Producer — KafkaProducerExample.java
The producer connects to localhost:9092 and sends 10 messages to the java-demo-topic topic.

```java

package com.example.kafka;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class KafkaProducerExample {

    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String TOPIC = "java-demo-topic";

    public static void main(String[] args) {

        Properties props = new Properties();

        props.put("bootstrap.servers", BOOTSTRAP_SERVERS);
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("acks", "all");
        props.put("enable.idempotence", "true");

        try (KafkaProducer<String, String> producer =
                     new KafkaProducer<>(props)) {

            for (int i = 1; i <= 10; i++) {

                String key = "key-" + i;
                String value = "Hello Kafka Message " + i;

                ProducerRecord<String, String> record =
                        new ProducerRecord<>(TOPIC, key, value);

                RecordMetadata metadata = producer.send(record).get();

                System.out.printf(
                        "Sent: key=%s, value=%s, partition=%d, offset=%d%n",
                        key,
                        value,
                        metadata.partition(),
                        metadata.offset()
                );
            }

            producer.flush();

            System.out.println("All messages sent successfully.");
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}

```

**Apache Kafka Java — Understanding Key and Value Serializers**
In a Kafka Java Producer, these two statements configure how Kafka converts Java objects into bytes before sending messages to the Kafka broker.

```java
props.put("key.serializer", StringSerializer.class.getName());
props.put("value.serializer", StringSerializer.class.getName());
```

1. Key Serializer
```java
props.put("key.serializer", StringSerializer.class.getName());
```


Purpose: Converts the Kafka message key from a Java String into a byte array (byte[]).

For example:
```
String key = "customer-101";
```


Kafka serializes the key before sending it to the broker.

The key is also used by Kafka's default partitioning logic to determine which partition receives the message when a key is provided and no partition is explicitly specified.
2. Value Serializer
```java
props.put("value.serializer", StringSerializer.class.getName());
```


Purpose: Converts the Kafka message value from a Java String into a byte array (byte[]).

For example:
```
String value = "Customer order created";
```

The value contains the actual message data that the producer sends to Kafka.

<img src="Apache_Kafka_Java_Example—Producer_and_Consumer_media/media/image3.png" style="width:5.0in;height:6.0in" />

**Other Kafka serializers**
Kafka supports different serializers depending on the Java data type.

| Java data type	| Kafka serializer     |
|-------------------|----------------------| 
| String	        | StringSerializer     | 
| Integer	        | IntegerSerializer    | 
| Long	            | LongSerializer       | 
| Double	        | DoubleSerializer     | 
| byte[]	        | ByteArraySerializer  | 

3. How serialization works
## 4. Kafka Consumer — KafkaConsumerExample.java
The consumer subscribes to java-demo-topic and continuously reads messages.

```java

package com.example.kafka;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class KafkaConsumerExample {

    private static final String BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String TOPIC = "java-demo-topic";
    private static final String GROUP_ID = "java-consumer-group";

    public static void main(String[] args) {

        Properties props = new Properties();

        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                BOOTSTRAP_SERVERS);

        props.put(ConsumerConfig.GROUP_ID_CONFIG, GROUP_ID);

        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());

        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());

        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        try (KafkaConsumer<String, String> consumer =
                     new KafkaConsumer<>(props)) {

            consumer.subscribe(Collections.singletonList(TOPIC));

            System.out.println("Waiting for Kafka messages...");

            while (true) {

                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {

                    System.out.printf(
                            "Received: key=%s, value=%s, partition=%d, offset=%d%n",
                            record.key(),
                            record.value(),
                            record.partition(),
                            record.offset()
                    );
                }
            }

        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}

```

Note: The consumer runs continuously until stopped. auto.offset.reset=earliest reads existing messages only when the consumer group has no committed offset for the partition.

## 5. Start Kafka locally
Ensure Kafka is running and accessible at localhost:9092.

If Kafka is installed locally, create the topic using the Kafka CLI:

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --create \
  --topic java-demo-topic \
  --partitions 3 \
  --replication-factor 1
```

Verify the topic:

```bash
kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --list
```


## 6. Build and run the Java application
**Step 1 — Build the project**
```bash
mvn clean package
```

**Step 2 — Start the consumer (Terminal 1)**
```bash
mvn exec:java -Dexec.mainClass=com.example.kafka.KafkaConsumerExample
```

**Step 3 — Start the producer (Terminal 2)**
```bash
mvn exec:java -Dexec.mainClass=com.example.kafka.KafkaProducerExample
```

The Maven exec:java command can resolve the execution plugin automatically. You can also configure exec-maven-plugin explicitly in pom.xml for repeatable builds.

## 7. Kafka Producer and Consumer architecture

<img src="Apache_Kafka_Java_Example—Producer_and_Consumer_media/media/image2.png" style="width:6.0in;height:6.0in" />

## 8. Expected output
PRODUCER OUTPUT
```
Sent: key=key-1, value=Hello Kafka Message 1, partition=0, offset=0
Sent: key=key-2, value=Hello Kafka Message 2, partition=2, offset=0
...
All messages sent successfully.
```


CONSUMER OUTPUT
```
Waiting for Kafka messages...
Received: key=key-1, value=Hello Kafka Message 1, partition=0, offset=0
Received: key=key-2, value=Hello Kafka Message 2, partition=2, offset=0
...
```


Partition assignments and offsets will vary depending on the topic configuration and previously published messages.

Result: The producer publishes messages to Kafka at localhost:9092, and the consumer retrieves and prints those messages.

# [README](./../../README.md)
