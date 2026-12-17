# Common_Apache_Kafka_Examples_Using_Java

Apache Kafka is commonly used for real-time data streaming, messaging, event-driven applications, log processing, and system integration.

The following examples use Java, Maven, and a local Kafka broker running at localhost:9092.
## 1. Common Kafka use cases

| #	Kafka example	                    | Description	                                            | Difficulty     |
|---------------------------------------|-----------------------------------------------------------|----------------| 
| 1	Simple Producer	                    | Send messages to a Kafka topic	                        | Beginner       |
| 2	Simple Consumer	                    | Read messages from a Kafka topic	                        | Beginner       |
| 3	Producer with Message Keys	        | Send messages with keys to control partition assignment	| Beginner       |
| 4	JSON Producer and Consumer	        | Send and receive JSON messages	                        | Intermediate   |
| 5	Consumer Groups	                    | Distribute message processing across consumers	        | Intermediate   |
| 6	Multiple Partitions	                | Process messages in parallel	                            | Intermediate   |
| 7	Manual Offset Commit	            | Control when consumed offsets are committed	            | Intermediate   |
| 8	Error Handling and Retries          | Handle temporary failures	                                | Intermediate   |
| 9	Dead Letter Topic (DLT)	            | Isolate messages that cannot be processed	                | Advanced       |
| 10 Kafka Streams	                    | Transform, filter, and aggregate event streams	        | Advanced       |
| 11 Database Change Data Capture (CDC) | Stream database changes into Kafka	                    | Advanced       |
| 12 Kafka to Databricks                | Stream Kafka data into Delta tables	                    | Advanced       |

## 2. Kafka Producer and Consumer architecture

<img src="Common_Apache_Kafka_Examples_Using_Java_media/media/image1.png" style="width:6.5in;height:5.0in" />

3. Java code examples
Example 1 — Simple Kafka Producer
Sends a message to a Kafka topic.
```java
Properties props = new Properties();

props.put("bootstrap.servers", "localhost:9092");
props.put("key.serializer",
        StringSerializer.class.getName());
props.put("value.serializer",
        StringSerializer.class.getName());

try (KafkaProducer<String, String> producer =
        new KafkaProducer<>(props)) {

    producer.send(
        new ProducerRecord<>(
            "orders",
            "order-101",
            "Order Created"
        )
    ).get();
}
```

Example 2 — Simple Kafka Consumer
Reads messages from a Kafka topic.
```java
Properties props = new Properties();

props.put("bootstrap.servers", "localhost:9092");
props.put("group.id", "order-group");
props.put("auto.offset.reset", "earliest");

props.put("key.deserializer",
        StringDeserializer.class.getName());
props.put("value.deserializer",
        StringDeserializer.class.getName());

try (KafkaConsumer<String, String> consumer =
        new KafkaConsumer<>(props)) {

    consumer.subscribe(List.of("orders"));

    while (true) {
        ConsumerRecords<String, String> records =
                consumer.poll(Duration.ofSeconds(1));

        for (ConsumerRecord<String, String> record : records) {
            System.out.println(record.value());
        }
    }
}
```

Example 3 — Producer with Message Keys
Kafka uses a message key to select a partition through its partitioning strategy.

```java
producer.send(new ProducerRecord<>(
        "orders", "customer-101", "Order A"));

producer.send(new ProducerRecord<>(
        "orders", "customer-101", "Order B"));

producer.send(new ProducerRecord<>(
        "orders", "customer-102", "Order C"));
```

Messages with the same key normally go to the same partition, assuming the topic's partition count and partitioner configuration remain unchanged.
Example 4 — JSON Message Producer
Send a JSON message representing a customer order.

```java
String json = """
    {
        "orderId": 101,
        "customerId": 5001,
        "status": "CREATED",
        "amount": 250.00
    }
    """;

producer.send(new ProducerRecord<>(
        "orders",
        "101",
        json
));
```

For production applications, use a JSON library such as Jackson to serialize Java objects reliably.
Example 5 — Manual Offset Commit
Manually commit offsets after successfully processing a batch.

```java
props.put("enable.auto.commit", "false");

try (KafkaConsumer<String, String> consumer =
        new KafkaConsumer<>(props)) {

    consumer.subscribe(List.of("orders"));

    while (true) {

        ConsumerRecords<String, String> records =
                consumer.poll(Duration.ofSeconds(1));

        for (ConsumerRecord<String, String> record : records) {
            processOrder(record.value());
        }

        if (!records.isEmpty()) {
            consumer.commitSync();
        }
    }
}
```

Here, processOrder() represents your application-specific processing method. If processing fails, the batch is not committed. This is a basic at-least-once processing pattern, so consumers must tolerate duplicate messages.
4. Recommended Maven project structure


<img src="Common_Apache_Kafka_Examples_Using_Java_media/media/image2.png" style="width:8.5in;height:7.0in" />


## 5. Which examples should you learn first?
I recommend learning them in this order:

1. Producer and Consumer — Understand basic message flow.
2. Message Keys and Partitions — Understand message ordering and distribution.
3. Consumer Groups — Understand parallel processing.
4. JSON Messages — Work with realistic application data.
5. Offset Management — Understand message delivery and recovery.
6. Error Handling and Dead Letter Topics — Build more reliable applications.
7. Kafka Streams — Process data continuously.
8. Kafka to Databricks — Build a real-time data engineering pipeline.

# [README](./../../README.md)
