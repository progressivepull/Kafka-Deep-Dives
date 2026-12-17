# How to install Apache Kafka on Debian

To install Apache Kafka on Debian, follow these steps. Since you're learning Kafka and Conduktor, I recommend installing Apache Kafka in KRaft mode (without ZooKeeper) on your Debian Linux VM.

We'll install:
- Apache Kafka
- Java 21
- Kafka broker and controller
- Kafka command-line tools
- A test topic, producer, and consumer
Kafka can run locally on your Debian VM without Docker or Kubernetes.

## 1. Update the system

```bash
sudo apt update
sudo apt upgrade -y
```


## 2. Install Java

Kafka requires Java.

```bash
sudo apt install default-jdk -y
``` 

Verify:

```bash
java -version
```

## 3. Download Kafka

Check the latest version at https://kafka.apache.org/downloads, then download it. Example:

```bash
wget https://downloads.apache.org/kafka/4.4.0/kafka_2.13-4.4.0.tgz
```

Extract it:

```bash
tar -xzf kafka_2.13-4.4.0.tgz
```

Move Kafka
```
sudo mv kafka_2.13-4.4.0 /opt/kafka
```

Verify the installation:
```bash
ls /opt/kafka
```
You should see directories such as:
```
bin
config
libs
licenses
NOTICE
```

## 4. Configure Kafka environment variables

Open your Bash configuration:
```bash
nano ~/.bashrc
```

Add these lines at the bottom:
```bash
export KAFKA_HOME=/opt/kafka
export PATH=$PATH:$KAFKA_HOME/bin
```

To save changes in the nano text editor, press Ctrl + O, then press Enter to confirm the file name.

**Common Save & Exit Shortcuts**

- **Save without exiting.** Press **Ctrl + O**, then Enter (or press Ctrl + S in modern versions to save immediately without a prompt).
- **Save and exit.** Press **Ctrl + X**, press **Y** when asked to save the modified buffer, and press Enter to confirm the file name.
- **Exit without saving.** Press **Ctrl + X**, then press **N**.
- **Cancel an exit prompt.** Press **Ctrl + C** to return to editing without losing your changes.

Verify:
```bash
echo $KAFKA_HOME
kafka-topics.sh --help
```

Open your terminal and run:
```bash
kafka-topics.sh --version
```

Output
```
4.4.0
```

## 5. Start Kafka

Modern Kafka can run without ZooKeeper using KRaft mode.

Generate a cluster ID:

```bash
cd /opt/kafka

KAFKA_CLUSTER_ID="$(bin/kafka-storage.sh random-uuid)"

echo $KAFKA_CLUSTER_ID
```

Format the storage directory:

```bash
kafka-storage.sh format \
  --standalone \
  --ignore-formatted \
  -t $KAFKA_CLUSTER_ID \
  -c /opt/kafka/config/server.properties
```

Alternatively, for a single-node server:

```bash
kafka-storage.sh format \
-t $KAFKA_CLUSTER_ID \
-c /opt/kafka/config/server.properties
```
Output
```
All of the log directories are already formatted.
```

Start Kafka:

```bash
kafka-server-start.sh /opt/kafka/config/server.properties
```

## 5. Test Kafka

Open another terminal.

Create a topic:

```bash
kafka-topics.sh \
--create \
--topic test \
--bootstrap-server localhost:9092
```

Output
```
Created topic test.
```

List topics:

```bash
kafka-topics.sh \
--list \
--bootstrap-server localhost:9092
```

Output
```
test
````

Start a producer:

```bash
kafka-console-producer.sh \
--topic test \
--bootstrap-server localhost:9092
```

<img src="Install_Apache_Kafka_on_Debian_media/media/image1.png" style="width:6.5in;height:3.0in" />

Start a consumer:

```bash
kafka-console-consumer.sh \
--topic test \
--from-beginning \
--bootstrap-server localhost:9092
```

<img src="Install_Apache_Kafka_on_Debian_media/media/image2.png" style="width:9.5in;height:5.0in" />

Type messages in the producer terminal and verify they appear in the consumer terminal.

# [README](./../../README.md)
