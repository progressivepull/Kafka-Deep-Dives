# Java Kafka Example — JSON Producer and Consumer
This example demonstrates how to send and receive JSON messages using Apache Kafka and Java.

We will use:
- Apache Kafka: Message broker running on localhost:9092.
- Java: Kafka producer and consumer applications.
- Jackson: Convert Java objects to JSON and JSON back to Java objects.
- Maven: Manage project dependencies.
- Kafka topic: json-topic.
## 1. Kafka JSON Producer and Consumer Architecture
<img src="JSON_Producer_and_Consumer_media/media/image1.png" style="width:8.0in;height:6.0in" />

## 2. Maven Project Structure
<img src="JSON_Producer_and_Consumer_media/media/image2.png" style="width:8.0in;height:6.0in" />

## 3. Maven Dependencies — pom.xml
The following Maven configuration includes Kafka clients and Jackson.

```xml
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         https://maven.apache.org/xsd/maven-4.0.0.xsd">

    <modelVersion>4.0.0</modelVersion>

    <groupId>com.example</groupId>
    <artifactId>kafka-json-example</artifactId>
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

        <dependency>
            <groupId>com.fasterxml.jackson.core</groupId>
            <artifactId>jackson-databind</artifactId>
            <version>2.20.1</version>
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


## 4. Create the Java Model — User.java
This class represents the data that will be sent through Kafka.

```java
package com.example.kafka.model;

public class User {

    private int id;
    private String name;
    private String email;

    public User() {
    }

    public User(int id, String name, String email) {
        this.id = id;
        this.name = name;
        this.email = email;
    }

    public int getId() {
        return id;
    }

    public void setId(int id) {
        this.id = id;
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public String getEmail() {
        return email;
    }

    public void setEmail(String email) {
        this.email = email;
    }
}

```

Example JSON representation:
```
{
  "id": 101,
  "name": "John",
  "email": "john@example.com"
}
```

## 5. JSON Producer — JsonProducer.java
The producer creates a Java User object, converts it into a JSON string, and sends it to the Kafka topic.

```java
package com.example.kafka.producer;

import com.example.kafka.model.User;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class JsonProducer {

    public static void main(String[] args) throws Exception {

        String topic = "json-topic";

        Properties props = new Properties();

        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG,
                "localhost:9092");

        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());

        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG,
                StringSerializer.class.getName());

        props.put(ProducerConfig.ACKS_CONFIG, "all");

        ObjectMapper mapper = new ObjectMapper();

        try (KafkaProducer<String, String> producer =
                     new KafkaProducer<>(props)) {

            User user = new User(
                    101,
                    "John",
                    "john@example.com"
            );

            String jsonMessage =
                    mapper.writeValueAsString(user);

            ProducerRecord<String, String> record =
                    new ProducerRecord<>(
                            topic,
                            String.valueOf(user.getId()),
                            jsonMessage
                    );

            producer.send(record).get();

            System.out.println(
                    "JSON Message Sent: " + jsonMessage
            );
        }
    }
}

```

**How the producer works**
1. Connects to Kafka at localhost:9092.
2. Creates a Java User object.
3. Converts the object to JSON using Jackson's ObjectMapper.
4. Sends the JSON string to json-topic.
5. Waits for Kafka to acknowledge the message.
Important: StringSerializer serializes the JSON string, not the Java object directly. Jackson performs the Java-to-JSON conversion.

## 6. JSON Consumer — JsonConsumer.java
The consumer reads JSON messages from Kafka and converts them back into Java User objects.

```java
package com.example.kafka.consumer;

import com.example.kafka.model.User;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class JsonConsumer {

    public static void main(String[] args) {

        String topic = "json-topic";

        Properties props = new Properties();

        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,
                "localhost:9092");

        props.put(ConsumerConfig.GROUP_ID_CONFIG,
                "json-consumer-group");

        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());

        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG,
                StringDeserializer.class.getName());

        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG,
                "earliest");

        ObjectMapper mapper = new ObjectMapper();

        try (KafkaConsumer<String, String> consumer =
                     new KafkaConsumer<>(props)) {

            consumer.subscribe(
                    Collections.singletonList(topic)
            );

            System.out.println(
                    "Waiting for JSON messages..."
            );

            while (true) {

                ConsumerRecords<String, String> records =
                        consumer.poll(Duration.ofMillis(1000));

                for (ConsumerRecord<String, String> record : records) {

                    try {

                        String jsonMessage = record.value();

                        User user = mapper.readValue(
                                jsonMessage,
                                User.class
                        );

                        System.out.println("Message Received");
                        System.out.println("Key: " + record.key());
                        System.out.println("ID: " + user.getId());
                        System.out.println("Name: " + user.getName());
                        System.out.println("Email: " + user.getEmail());

                    } catch (Exception e) {
                        System.err.println(
                                "Invalid JSON message: " + e.getMessage()
                        );
                    }
                }
            }
        }
    }
}

```

**How the consumer works**
1. Connects to the Kafka broker.
2. Subscribes to json-topic.
3. Polls Kafka for incoming messages.
4. Reads the message value as a JSON string.
5. Uses Jackson to deserialize JSON into a User object.
6. Prints the user's information.
The consumer runs continuously until stopped. The example uses Kafka's default automatic offset commits, so it is intended for learning rather than guaranteed processing.

## 7. Run the Kafka JSON Example
**Step 1 — Start Kafka**
Make sure your Kafka broker is running on localhost:9092.

**Step 2 — Create the Kafka topic**
From your Kafka installation directory:

```bash
bin/kafka-topics.sh \
  --create \
  --topic json-topic \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

**Step 3 — Build the Maven project**
```bash
mvn clean compile
```


**Step 4 — Run the JSON Consumer**
Open terminal 1:
```bash
mvn exec:java \
  -Dexec.mainClass=com.example.kafka.consumer.JsonConsumer
```


**Step 5 — Run the JSON Producer**
Open terminal 2:
```bash
mvn exec:java \
  -Dexec.mainClass=com.example.kafka.producer.JsonProducer
```

## 8. Expected Output
**Producer terminal**
Message sent

```
JSON Message Sent: {"id":101,"name":"John","email":"john@example.com"}
```



**Consumer terminal**
Message received

```
Waiting for JSON messages...

Message Received
Key: 101
ID: 101
Name: John
Email: john@example.com
```


## 9. Important Kafka and Jackson Classes

| Class | Purpose |
|-------|---------|
| `KafkaProducer` | Sends messages to Apache Kafka topics. |
| `ProducerRecord` | Represents a Kafka message containing a topic, key, and value. |
| `KafkaConsumer` | Receives messages from Apache Kafka topics. |
| `ConsumerRecords` | Contains a collection of messages returned by the Kafka consumer during polling. |
| `ObjectMapper` | Converts Java objects to JSON and deserializes JSON into Java objects using Jackson. |
| `StringSerializer` | Converts Java strings into byte arrays before sending messages to Kafka. |
| `StringDeserializer` | Converts Kafka message bytes back into Java strings. |

10. Summary
The complete JSON message flow is:

```
Java User Object
       |
       v
Jackson ObjectMapper
       |
       v
JSON String
       |
       v
Kafka Producer
       |
       v
Kafka Topic: json-topic
       |
       v
Kafka Consumer
       |
       v
Jackson ObjectMapper
       |
       v
Java User Object
```


**Key takeaway:** Kafka transports the message, while Jackson handles JSON serialization and deserialization. This separation makes it easy to exchange structured data between Java applications.

# [README](./../../README.md)
