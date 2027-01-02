# Kafka-Deep-Dives

# Tutorials
* [Complete Guide to Apache Kafka for Beginners](/Complete_Guide_to_Apache_Kafka_for_Beginners/context.md)

# Table of Contents

**Debian Linux**
* [How to install Apache Kafka on Debian](./Table_of_Contents/Install_Apache_Kafka_on_Debian/Install_Apache_Kafka_on_Debian.md)

**Problems and Fixes**  
* [Conduktor and Debian Kafka connecting to different Kafka Brokers](./Table_of_Contents/Conduktor_and_Kafka_Different_Brokers/Conduktor_and_Kafka_Different_Brokers.md)
                       
**List Java Application**
* [Common_Apache_Kafka_Examples_Using_Java](./Table_of_Contents/Common_Apache_Kafka_Examples_Using_Java/Common_Apache_Kafka_Examples_Using_Java.md)

**Java Application**  
Beginner                        
* [Simple Producer and Consumer](./Table_of_Contents/Simple_Producer_and_Consumer/Simple_Producer_and_Consumer.md)
* [Producer with Message Keys](./Table_of_Contents/Producer_with_Message_Keys/Producer_with_Message_Keys.md)

Intermediate                        
* [JSON Producer and Consumer](./Table_of_Contents/JSON_Producer_and_Consumer/JSON_Producer_and_Consumer.md)
* [Consumer Groups](./Table_of_Contents/Consumer_Groups/Consumer_Groups.md)
* [Multiple Partitions](./Table_of_Contents/Multiple_Partitions/Multiple_Partitions.md)
* [Multiple Partition Bash Scripts](./Table_of_Contents/Multiple_Partition_Bash_Scripts/Multiple_Partition_Bash_Scripts.md)
* [Manual Offset Commit](./Table_of_Contents/Manual_Offset_Commit/Manual_Offset_Commit.md)
* [Error Handling and Retries](./Table_of_Contents/Error_Handling_and_Retries/Error_Handling_and_Retries.md)

Advanced
*  [Dead Letter Topic (DLT)](./Table_of_Contents/Dead_Letter_Topic/Dead_Letter_Topic.md)
*  [Kafka Streams](./Table_of_Contents/Kafk_Streams/Kafk_Streams.md)
*  [Database Change Data Capture (CDC)](./Table_of_Contents/Database_Change_Data_Capture/Database_Change_Data_Capture.md)
*  [Kafka to Databricks](./Table_of_Contents/Kafka_to_Databricks/Kafka_to_Databricks.md)


# Introduction to Apache Kafka

Apache Kafka is an open-source distributed event streaming platform designed to handle high-volume, real-time data streams. Originally developed by LinkedIn and later donated to the Apache Software Foundation, Kafka is widely used for building real-time data pipelines, event-driven applications, and streaming analytics systems.

At its core, Kafka enables applications to publish, store, process, and consume streams of records efficiently and reliably. It is capable of handling millions of messages per second while ensuring scalability, fault tolerance, and high availability.

## Why Kafka?

Modern applications generate large amounts of data from sources such as web applications, mobile devices, sensors, databases, and microservices. Kafka acts as a central platform that allows these systems to exchange data in real time without direct dependencies on each other.

Key benefits of Kafka include:

* High throughput and low latency
* Horizontal scalability across multiple servers
* Fault tolerance through data replication
* Durable message storage
* Real-time data processing capabilities
* Integration with various data sources and applications


## Core Components of Kafka
**Producer**

A producer is an application that sends messages (events) to Kafka topics.

**Topic**

A topic is a logical category or channel where messages are stored. Producers write data to topics, and consumers read data from topics.

**Broker**

A broker is a Kafka server responsible for storing and serving messages. A Kafka cluster typically consists of multiple brokers.

**Consumer**

A consumer reads and processes messages from Kafka topics.

**Partition**

Topics are divided into partitions, allowing Kafka to distribute data across multiple brokers and process it in parallel.

**Consumer Group**

Multiple consumers can work together as a consumer group to increase processing capacity and provide fault tolerance.

## How Kafka Works
1. Producers send messages to a Kafka topic.
2. Kafka brokers store the messages in topic partitions.
3. Consumers subscribe to topics and read messages.
4. Kafka retains messages for a configurable period, allowing consumers to replay historical data if needed.

<img src="README_media/media/image1.png" style="width:7.5in;height:3.5in" />
				
* **Producer:** Applications, microservices, database changes, and log files.
* **Kafka Topic:** A logical channel that organizes messages.
* **Partitions:** Messages are distributed across multiple partitions.
* **Kafka Broker:** Stores and manages topic partitions.
* **Consumer:** Reads messages for applications, analytics, monitoring, and data processing.
* **Arrows:** Show the direction of message flow.

## Common Use Cases
* Log aggregation and monitoring
* Real-time analytics
* Event sourcing
* Data integration between systems
* Stream processing
* Microservices communication
* Internet of Things (IoT) data collection


# Best Kafka management tools for Debian


**1. Conduktor**
- Desktop graphical interface.
- Browse topics and messages.
- Manage consumer groups.
- Inspect Kafka clusters.
- You have already been testing this tool.
  
  Good desktop option

[Condukor Official Website](https://www.conduktor.io/)

**2. Kafka UI**
- Browser-based dashboard.
- View topics and messages.
- Create and delete topics.
- Inspect consumer groups.
- Monitor broker information.
  
  My recommendation for Debian

[Kafka UI Official Website](https://github.com/provectus/kafka-ui)

**3. AKHQ**
- Web-based Kafka management.
- Browse topics and messages.
- Manage consumer groups.
- View Kafka configuration.

[AKHQ Official Website](https://akhq.io/)


**4. Kafdrop**
- Lightweight web interface.
- Browse Kafka topics.
- View messages.
- Inspect partitions and offsets.


[Kafdrop Official Website](https://github.com/obsidiandynamics/kafdrop)


# Your services
| Service	| Address| 
|---------------|---------------------------------| 
| Conduktor Console | 	http://localhost:8080| 
| Kafka UI	| http://localhost:8085| 

# Docker
**Start Docker**

Start the Docker service:
```bash
sudo systemctl start docker
```
Enable Docker at startup:
```bash
sudo systemctl enable docker
 ```

Check its status:
```bash
sudo systemctl status docker
```
You should see:
```
Active: active (running)
```
Press q to exit the status screen.

**Verify Docker installation**

Check the Docker version:

```bash
docker --version
```

Check Docker Compose:
```bash
docker compose version
 ```

Run your first Docker container:

```bash
sudo docker run hello-world
```
If the installation works, you'll see:

```
Hello from Docker!
```


# Condukor Console 

**Start Condukor Console**
```bash
curl -fL https://releases.conduktor.io/quick-start | docker compose -f - up
```
Access the Console at localhost:8080

# Kafka UI 

**Check existing containers**

Open your terminal and run:
```bash
docker ps -a
```
Look for a container named kafka-ui.

**If do not see kafka-ui running**

Start Kafka UI on port 8085
```bash
docker run -d \
  --name kafka-ui \
  --network john_default \
  -p 8085:8080 \
  -e DYNAMIC_CONFIG_ENABLED=true \
  -e KAFKA_CLUSTERS_0_NAME=local \
  -e KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=redpanda-0:9092 \
  ghcr.io/kafbat/kafka-ui:latest
```

**Start Kafka-ui**
```bash
docker start kafka-ui
```

# Basic Commands
Since you're running Kafka in KRaft mode (without ZooKeeper), you must initialize Kafka's storage before starting the broker.

## Initialize Kafka storage
**From your Kafka installation directory:**

**Generate a Kafka cluster ID:**
```bash
KAFKA_CLUSTER_ID=$(kafka-storage.sh random-uuid)
```

**Format the storage using your configuration:**
```bash
kafka-storage.sh format \
  -t "$KAFKA_CLUSTER_ID" \
  -c /opt/kafka/config/server.properties \
  --standalone
```

This creates the required metadata files and initializes the storage.'

**Start Kafka**
```bash
kafka-server-start.sh /opt/kafka/config/server.properties
````


It should display your cluster ID and node ID.

Important: Format storage only once for a new cluster. Don't reformat existing Kafka data because that can destroy your stored topics and messages.

## Stop Kafka Server
**Standard stop command**

```bash
kafka-server-stop.sh
```
This sends a SIGTERM signal to the kafka.Kafka JVM process so it can flush logs and shut down gracefully.

**Verify it stopped**

Wait a few seconds and check whether any Kafka Java process is still running:
```bash
jps -l | grep -i kafka
```
If nothing prints, Kafka has stopped and it's safe to wipe /tmp/kraft-combined-logs and re-format.

**If it's still running**
- Started via systemd:bash
```bash
sudo systemctl stop kafka
```
**Stop the service and turn off boot auto-start:bash**
If you run Kafka directly on Linux as a systemd service, stopping it once won't stop boot-time starts, and Restart= in the unit file can revive it after a crash.
```bash
sudo systemctl disable --now kafka
```
To check whether your Apache Kafka service is running, stopped, or failed.

```bash
sudo systemctl status kafka
```

Check only the service state
```
systemctl is-active kafka
```
Possible results:

| Output	     | Meaning    |
|----------------|------------|
| active	     | Running    |
| inactive	     | Stopped    |
| failed         | Failed     |
| activating     | 	Starting  |

Check whether Kafka starts automatically

```bash
systemctl is-enabled kafka
```
- Process stuck after kafka-server-stop.sh: Find the PID from jps -l (or pgrep -f kafka.Kafka) and force-stop it:bash
```bash
kill -9 <PID>
```



## Delete a Kafka Topic 
**Delete a topic**
```bash
kafka-topics.sh --delete \
  --topic my-topic \
  --bootstrap-server localhost:9092
```

**Replace my-topic with your topic name.**
List topics
```bash
kafka-topics.sh --list \
  --bootstrap-server localhost:9092
```


**Verify topic deletion**
```bash
kafka-topics.sh --describe \
  --topic my-topic \
  --bootstrap-server localhost:9092
```

## Conclusion

Apache Kafka is a powerful platform for building scalable, reliable, and real-time data streaming applications. Its distributed architecture, fault tolerance, and high performance make it a popular choice for organizations that need to process and move large volumes of data efficiently across modern software systems.
