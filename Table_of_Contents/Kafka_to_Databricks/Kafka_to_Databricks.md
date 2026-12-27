# Java Kafka to Databricks: Stream Kafka Data into Delta Tables

## 1. Objective

Build an end-to-end demonstration in which a **Java Kafka producer** sends JSON order events to a Kafka topic and a **Databricks Structured Streaming (PySpark)** job reads the topic and writes the events to a **Delta table**. Java produces the events; Databricks processes and stores them. The Databricks notebook is Python because that is a common, supported interface for Spark Structured Streaming.

The tutorial includes:
1. Complete Java Kafka Producer code.
2. Maven pom.xml configuration.
3. Kafka topic creation commands.
4. Databricks Structured Streaming PySpark code.
5. Delta table creation and SQL queries.
6. Step-by-step execution instructions.
7. Expected results and troubleshooting.
8. Security, checkpointing, and production best practices.

## 2. Architecture

<img src="Kafka_to_Databricks_media/media/image1.png" style="width:6.0in;height:6.0in" />

> **Important:** Databricks compute must have network connectivity to the Kafka brokers. A Kafka address such as `localhost:9092` on your laptop is **not** reachable as the same machine from Databricks. Use a reachable broker DNS name, private network endpoint, or managed Kafka service, and configure authentication and TLS for production.

## 3. Example project structure

<img src="Kafka_to_Databricks_media/media/image2.png" style="width:6.0in;height:6.0in" />

## 4. Requirements

- Java 17 or later and Maven 3.9+ (for this example).
- Running Kafka cluster and an `orders` topic.
- Databricks workspace with Unity Catalog permissions to create or write a table, a cluster/job compute configuration supporting Structured Streaming and Kafka, and access to a durable checkpoint location.
- Kafka connector libraries supported by your Databricks Runtime. Some runtimes require adding the matching Spark Kafka connector dependency; follow the documentation for your specific runtime rather than guessing a connector version.
- A network path and suitable Kafka credentials from Databricks to Kafka.

### Create the topic (from a machine with Kafka CLI access)

```bash
kafka-topics.sh --bootstrap-server localhost:9092 \
  --create --if-not-exists --topic orders --partitions 3 --replication-factor 1
```

`--replication-factor 1` is only suitable for a single-broker development environment. For a production cluster, configure replication according to your Kafka deployment.

## 5. Maven configuration: `pom.xml`

```xml
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0 https://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <groupId>com.example</groupId>
    <artifactId>kafka-to-databricks</artifactId>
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
                <groupId>org.apache.maven.plugins</groupId>
                <artifactId>maven-compiler-plugin</artifactId>
                <version>3.13.0</version>
            </plugin>
            <plugin>
                <groupId>org.codehaus.mojo</groupId>
                <artifactId>exec-maven-plugin</artifactId>
                <version>3.5.0</version>
                <configuration>
                    <mainClass>com.example.kafka.OrderProducer</mainClass>
                </configuration>
            </plugin>
        </plugins>
    </build>
</project>
```

The versions above are illustrative pinned versions; align them with your organization's supported versions and security updates.

## 6. Java Kafka producer: `src/main/java/com/example/kafka/OrderProducer.java`

```java
package com.example.kafka;

import java.util.Properties;
import java.util.concurrent.ExecutionException;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

public class OrderProducer {
    public static void main(String[] args) throws ExecutionException, InterruptedException {
        String bootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrap);
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());
        props.put("acks", "all");
        props.put("enable.idempotence", "true");

        // Development example only: use a secure Kafka connection in production.
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            String[] orders = {
                "{\"order_id\":101,\"customer_id\":\"C001\",\"product\":\"Laptop\",\"quantity\":1,\"price\":899.99}",
                "{\"order_id\":102,\"customer_id\":\"C002\",\"product\":\"Mouse\",\"quantity\":2,\"price\":25.50}",
                "{\"order_id\":103,\"customer_id\":\"C003\",\"product\":\"Keyboard\",\"quantity\":1,\"price\":75.00}"
            };
            for (int i = 0; i < orders.length; i++) {
                ProducerRecord<String, String> record =
                    new ProducerRecord<>("orders", String.valueOf(101 + i), orders[i]);
                RecordMetadata metadata = producer.send(record).get();
                System.out.printf("Sent order to %s partition=%d offset=%d%n",
                    metadata.topic(), metadata.partition(), metadata.offset());
            }
        }
    }
}
```

Run the producer:

```bash
mvn clean compile
mvn exec:java
```

To use a nonlocal Kafka endpoint:

```bash
export KAFKA_BOOTSTRAP_SERVERS="broker.example.internal:9092"
mvn exec:java
```

> The sample producer uses plaintext Kafka settings for a local demo. For production, configure `security.protocol`, SASL/TLS settings, and credentials securely (for example, environment variables or a secret manager), rather than hardcoding passwords in Java.

## 7. Databricks notebook: `databricks/kafka_to_delta.py`

The code below is intended for a Databricks Python notebook or Python job. Replace the catalog/schema, broker address, and checkpoint location with values appropriate for your workspace.

```python
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, LongType, StringType,
    IntegerType, DoubleType
)

# Replace these example values for your environment.
bootstrap_servers = "broker.example.internal:9092"
topic_name = "orders"
target_table = "main.demo.kafka_orders"
checkpoint_path = "/Volumes/main/demo/checkpoints/kafka_orders"

# Ensure the catalog/schema and checkpoint Volume already exist,
# and that the job identity has appropriate permissions.
order_schema = StructType([
    StructField("order_id", LongType(), True),
    StructField("customer_id", StringType(), True),
    StructField("product", StringType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("price", DoubleType(), True),
])

kafka_df = (
    spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic_name)
        .option("startingOffsets", "earliest")
        .load()
)

orders_df = (
    kafka_df
        .select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("json_value"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        .withColumn("order", F.from_json(F.col("json_value"), order_schema))
        .select("kafka_key", "kafka_timestamp", "kafka_topic",
                "kafka_partition", "kafka_offset", "order.*")
        .filter(
            F.col("order_id").isNotNull()
            & F.col("quantity").isNotNull()
            & (F.col("quantity") > 0)
            & F.col("price").isNotNull()
            & (F.col("price") >= 0)
        )
        .withColumn("total_amount", F.col("quantity") * F.col("price"))
)

query = (
    orders_df.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", checkpoint_path)
        .toTable(target_table)
)

# For an interactive demonstration, leave the query running.
# In a production job, configure an appropriate trigger and lifecycle.
query.awaitTermination()
```

**Kafka authentication:** The notebook above assumes an unsecured development broker. For secured Kafka, supply the supported Kafka source options (such as `kafka.security.protocol`, `kafka.sasl.mechanism`, and `kafka.sasl.jaas.config` or TLS trust settings) according to your Kafka deployment. Retrieve credentials from Databricks secrets or an approved secret provider. Do not put credentials in notebook source control.

**Checkpoint behavior:** `startingOffsets="earliest"` applies only when the stream starts without an existing checkpoint. Subsequent restarts resume from checkpointed offsets. Use a stable, durable, unique checkpoint directory per streaming query; never casually delete it.

**Duplicate handling:** Kafka ingestion can be replayed after failures or checkpoint changes. The example writes one row per accepted Kafka event, not an upsert keyed by `order_id`. For update/delete semantics or business-key deduplication, design an explicit idempotent `foreachBatch`/`MERGE` pipeline.

**Invalid data:** The example filters malformed and nonpositive orders. Production pipelines should also preserve rejected records in a quarantine/dead-letter table for investigation instead of silently discarding them.

## 8. Prepare Databricks destinations

Run the following in a Databricks SQL editor or `%sql` notebook cell, adjusting the names and permissions for your environment:

```sql
CREATE SCHEMA IF NOT EXISTS main.demo;

-- Run only if you have permission to create volumes.
CREATE VOLUME IF NOT EXISTS main.demo.checkpoints;

-- The streaming write can create the table if supported and authorized,
-- but creating it explicitly makes the schema and location easier to manage.
CREATE TABLE IF NOT EXISTS main.demo.kafka_orders (
    kafka_key STRING,
    kafka_timestamp TIMESTAMP,
    kafka_topic STRING,
    kafka_partition INT,
    kafka_offset BIGINT,
    order_id BIGINT,
    customer_id STRING,
    product STRING,
    quantity INT,
    price DOUBLE,
    total_amount DOUBLE
) USING DELTA;
```

The example uses a Unity Catalog Volume for checkpoints. Verify that your compute access mode and Databricks Runtime support the chosen path and that the job principal has read/write permissions.

## 9. Verify streamed records

After starting the Databricks streaming query, run the Java producer. Then execute:

```sql
SELECT order_id, customer_id, product, quantity, price, total_amount
FROM main.demo.kafka_orders
ORDER BY order_id;
```

Expected example output (once all three events have been ingested):

| order_id | customer_id | product | quantity | price | total_amount |
|---:|---|---|---:|---:|---:|
| 101 | C001 | Laptop | 1 | 899.99 | 899.99 |
| 102 | C002 | Mouse | 2 | 25.50 | 51.00 |
| 103 | C003 | Keyboard | 1 | 75.00 | 75.00 |

Example aggregation:

```sql
SELECT product, SUM(total_amount) AS sales
FROM main.demo.kafka_orders
GROUP BY product
ORDER BY sales DESC;
```

## 10. How the components work

| Component | Purpose |
|---|---|
| `pom.xml` | Declares Kafka Java client and Maven build plugins. |
| `OrderProducer.java` | Publishes JSON order events to the `orders` topic. |
| Kafka topic `orders` | Buffers and partitions incoming events. |
| `kafka_to_delta.py` | Reads Kafka records using Spark Structured Streaming, parses JSON, validates orders, and writes Delta. |
| Checkpoint directory | Stores progress and recovery metadata for the streaming query. |
| Delta table `main.demo.kafka_orders` | Stores processed events for SQL and analytics. |

## 11. Production considerations

1. **Networking:** Databricks must resolve and connect to all Kafka broker addresses advertised by the cluster.
2. **Security:** Prefer TLS/SASL and secret-managed credentials; use least-privilege Kafka ACLs and Unity Catalog permissions.
3. **Schema evolution:** Use a schema registry or a managed schema-evolution strategy when event fields change.
4. **Idempotency:** Define deduplication/upsert rules before treating repeated `order_id` events as current state.
5. **Monitoring:** Monitor consumer lag, query failures, throughput, checkpoint storage, and invalid records.
6. **Recovery:** Keep checkpoints durable; plan for topic retention, offset expiration, and disaster recovery.
7. **Operations:** Deploy the notebook as a Databricks Job with an appropriate streaming trigger, restart policy, and alerts.
8. **Cost:** Select compute and triggers based on expected event rate and latency requirements.

## 12. Troubleshooting

| Problem | Check |
|---|---|
| Kafka connection timeout | Broker DNS, advertised listeners, routing, firewalls, TLS/SASL. |
| Kafka data not arriving | Topic name, producer send errors, stream status, checkpoint offsets. |
| `Failed to find data source: kafka` | Add the compatible Spark Kafka connector for your runtime if it is not already available. |
| Delta table permission error | Unity Catalog grants and checkpoint Volume permissions. |
| Unexpected duplicates | Replays, multiple producer runs, missing business-key deduplication. |
| JSON fields are null | JSON shape, schema types, invalid payloads, field names. |

## 13. Summary

**Java Kafka Producer → Kafka `orders` topic → Databricks Structured Streaming → Delta table → Databricks SQL.**

This example demonstrates *event ingestion*, not database CDC or transactional updates. For database change data capture, a source connector such as Debezium can publish database change events to Kafka, after which a Databricks pipeline can interpret INSERT/UPDATE/DELETE operations and apply them to Delta tables.
