# Conduktor and Debian Kafka connecting to different Kafka Brokers

## Problems
Your Conduktor and Debian Kafka commands are connecting to different Kafka brokers.

In Conduktor click on **Settings**

<img src="Conduktor_and_Kafka_Different_Brokers_media/media/image1.png" style="width:8.0in;height:6.0in" />

Select the **Clusters** from the left side of the website. The click on the three dots then **Edit configuration**.
<img src="Conduktor_and_Kafka_Different_Brokers_media/media/image2.png" style="width:8.0in;height:6.0in" />

Your Conduktor configuration says:
Cluster Name: local-kafka
Bootstrap Servers: redpanda-0:9092

<img src="Conduktor_and_Kafka_Different_Brokers_media/media/image3.png" style="width:8.0in;height:6.0in" />


But your Debian command connects to:
localhost:9092


These are two different addresses.
**What this means**
| Application	    | Kafka broker         | 
|-------------------|----------------------| 
| Conduktor	        | redpanda-0:9092      | 
| Debian terminal	| localhost:9092       | 


redpanda-0 is likely a Docker container running Redpanda, which is Kafka-compatible.

Your Debian Kafka installation under /opt/kafka is a separate broker.
**Verify your Docker containers**
Run this on Debian:
```bash
docker ps -a
```

Look for a container named redpanda-0.

Then run:
```bash
docker inspect redpanda-0
```

**Check topics in Redpanda**
Try:
```bash
docker exec -it redpanda-0 \
  rpk topic list
```
<img src="Conduktor_and_Kafka_Different_Brokers_media/media/image4.png" style="width:7.0in;height:4.0in" />

This should show the topics available in Redpanda.

<img src="Conduktor_and_Kafka_Different_Brokers_media/media/image5.png" style="width:8.0in;height:6.0in" />

## Fix
You can configure Conduktor to connect to your Apache Kafka installation under /opt/kafka instead of Redpanda.

You do not need to reinstall Conduktor or Apache Kafka.

Your desired setup will be:

<img src="Conduktor_and_Kafka_Different_Brokers_media/media/image6.png" style="width:5.0in;height:3.0in" />

There is one important detail: if Conduktor runs inside Docker, its localhost refers to its own container, not your Debian host. We need to configure the correct Docker-to-host connection.

**Step 1. Verify Apache Kafka is running**
On Debian, run:
```bash
jps
```

You should see a Kafka process.

Also check:
```bash
sudo ss -lntp | grep 9092
```

**Step 2. Find your Debian IP address**
Run:
```bash
hostname -I
```

You might see something like:
```
192.168.1.105
```

We will use your actual IP address for the Docker connection.
**Step 3. Update Apache Kafka configuration**
Open:
```bash
sudo nano /opt/kafka/config/server.properties
```

Find the listener settings.

For a single PLAINTEXT client listener, configure:
```bash
listeners=PLAINTEXT://0.0.0.0:9092,CONTROLLER://:9093

advertised.listeners=PLAINTEXT://YOUR_DEBIAN_IP:9092

listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT,SSL:SSL,SASL_PLAINTEXT:SASL_PLAINTEXT,SASL_SSL:SASL_SSL
```

Replace YOUR_DEBIAN_IP with the address from Step 2.

Keep the other Kafka settings unchanged.

Important: This changes the address Kafka advertises to clients. Restart Kafka after making the change. Your Debian clients can still initially connect using localhost:9092, provided the advertised IP is reachable.
**Step 4. Configure Conduktor**
Open your Conduktor cluster settings.

Change:
Setting	Current	New
Cluster Name	local-kafka	apache-kafka
Bootstrap Servers	redpanda-0:9092	YOUR_DEBIAN_IP:9092
Keep security settings as PLAINTEXT / no authentication if that matches your Kafka configuration.
**Step 5. Verify the connection**
From Debian:
```bash
kafka-topics.sh --list \
  --bootstrap-server localhost:9092
```

Create a test topic:
```bash
kafka-topics.sh --create \
  --topic test-apache-kafka \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```
  
  Your output confirms that Apache Kafka is running successfully on Debian.

# Example Output
We also have the information needed to configure Conduktor.
## 1. What your output tells us

| Item	              | Result                  |
|---------------------|-------------------------|
| Apache Kafka process| Running (PID 9265)      |
| Kafka listener	  | 0.0.0.0:9092            |
| Docker listener	  | 0.0.0.0:19092           |
| Debian IP	          | 192.168.153.133         |
| Docker bridge IPs	  | 172.17.0.1, 172.18.0.1  |



Your Apache Kafka is listening on port 9092. Port 19092 is being published by Docker, likely for another Kafka-compatible service.

Important: We should leave Redpanda on port 19092 and avoid changing its configuration.

## 2. Update Apache Kafka's advertised address
Open the configuration:
```bash
sudo nano /opt/kafka/config/server.properties
```

Find:
```
advertised.listeners=PLAINTEXT://localhost:9092,CONTROLLER://localhost:9093
```

Replace it with:
```
advertised.listeners=PLAINTEXT://192.168.153.133:9092
```

This tells Kafka to advertise an address that Conduktor can reach from outside the Kafka process.

Keep your existing listeners setting:
```
listeners=PLAINTEXT://:9092,CONTROLLER://:9093
```

Save with Ctrl+O, Enter, then Ctrl+X.
## 3. One more check before restarting Kafka
Run:
```bash
docker ps -a
```

I want to identify the actual Conduktor container and its Docker network.

**Why this matters:** Kafka advertises its address to clients after the initial connection. If it advertises localhost:9092, Conduktor inside Docker may try to connect to itself instead of Debian.

## 4. Our target configuration

<img src="Conduktor_and_Kafka_Different_Brokers_media/media/image7.png" style="width:8.0in;height:6.0in" />

Send me the output of docker ps -a before restarting anything. We'll finish the connection without disturbing your Redpanda installation.
