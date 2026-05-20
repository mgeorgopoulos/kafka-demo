# Kafka Demo — Spring Boot

A Spring Boot application demonstrating Apache Kafka fundamentals including message producing, consuming, idempotency, retries, dead letter queues (DLQ), and topic reading.

---

## 🏗️ Architecture

```
REST Client
    │
    ▼
MessageController          ← POST /api/messages
    │
    ▼
MessageProducer            ← Sends to demo-topic (idempotent, retries enabled)
    │
    ▼
Kafka (demo-topic)
    │
    ├──▶ MessageConsumer        ← Processes messages (offset: latest)
    │         │ on error (3 retries)
    │         ▼
    │    demo-topic.DLT         ← Dead Letter Topic
    │
    └──▶ TopicReaderConsumer    ← Reads ALL messages from beginning on every startup
              │
              ▼
         TopicReaderController  ← GET /api/reader/topic
                                ← GET /api/reader/dlq
```

---

## 📦 Project Structure

```
src/main/java/eu/thesoftwarelab/kafka/demo/
├── KafkaDemoApplication.java
├── config/
│   ├── KafkaConsumerConfig.java     # Two consumer factories: latest & earliest offset
│   ├── KafkaProducerConfig.java     # ProducerListener for global send error/success logging
│   └── KafkaTopicConfig.java        # Creates demo-topic and demo-topic.DLT
├── producer/
│   └── MessageProducer.java         # Sends messages with idempotency + retries
├── consumer/
│   ├── MessageConsumer.java         # Processes messages, retries 3x, routes to DLT on failure
│   └── TopicReaderConsumer.java     # Reads all messages from topic and DLT from the beginning
└── controller/
    ├── MessageController.java       # POST /api/messages
    └── TopicReaderController.java   # GET /api/reader/topic, GET /api/reader/dlq
```

---

## 🚀 Getting Started

### Prerequisites
- Java 17+
- Docker & Docker Compose
- Gradle

### 1. Start Kafka
```bash
docker compose up -d
```

Kafka runs in **KRaft mode** (no Zookeeper) on `localhost:9092`.

### 2. Run the Application
```bash
./gradlew bootRun
```

### 3. Stop Kafka
```bash
docker compose down
```

---

## 🌐 REST API

### Publish a Message
```http
POST /api/messages
Content-Type: application/json

{ "message": "hello world" }
```

**Response:**
```json
{
  "status": "accepted",
  "key": "4fe6a3d3-8535-4252-aad9-e44ca4515ba2",
  "message": "hello world"
}
```

> 💡 **Trigger DLQ flow:** Send a message containing the word `"error"` (e.g. `{"message": "test error"}`) to simulate a processing failure. After 3 retries, the message is routed to `demo-topic.DLT`.

---

### Get All Topic Messages
```http
GET /api/reader/topic
```
Returns all messages ever published to `demo-topic` (reads from the beginning on every app startup).

---

### Get All DLQ Messages
```http
GET /api/reader/dlq
```
Returns all messages in `demo-topic.DLT` (dead letter queue).

---

## ⚙️ Configuration

Key settings in `application.properties`:

| Property | Value | Description |
|----------|-------|-------------|
| `spring.kafka.bootstrap-servers` | `localhost:9092` | Kafka broker address |
| `spring.kafka.producer.properties.enable.idempotence` | `true` | Prevents duplicate messages on retry |
| `spring.kafka.producer.retries` | `10` | Producer retry attempts on transient failures |
| `spring.kafka.producer.acks` | `all` | Strongest delivery guarantee (all replicas must ack) |
| `spring.kafka.producer.properties.max.in.flight.requests.per.connection` | `5` | Max unacknowledged requests (required for idempotence) |
| `spring.kafka.consumer.auto-offset-reset` | `latest` | `MessageConsumer` only reads new messages |
| `spring.kafka.consumer.isolation-level` | `read_committed` | Consumer only reads committed (non-transactional) messages |
| `app.kafka.topic` | `demo-topic` | Main topic name |
| `app.kafka.dlq-topic` | `demo-topic.DLT` | Dead letter topic name |

---

## 🔄 Message Flow

### Happy Path
```
POST /api/messages { "message": "hello" }
  → MessageProducer sends to demo-topic
  → MessageConsumer receives and logs the message
  → TopicReaderConsumer also receives and stores it
  → GET /api/reader/topic returns the message
```

### Error / DLQ Path
```
POST /api/messages { "message": "test error" }
  → MessageProducer sends to demo-topic
  → MessageConsumer throws RuntimeException
  → Retried 3 times (via @RetryableTopic)
  → After 3 failures → routed to demo-topic.DLT
  → TopicReaderConsumer reads from DLT
  → GET /api/reader/dlq returns the message
```

---

## 🔑 Key Kafka Concepts Demonstrated

| Concept | Implementation |
|---------|---------------|
| **Idempotent Producer** | `enable.idempotence=true` — no duplicate writes on retry |
| **Producer Retries** | `retries=10` — automatic retry on transient failures |
| **Consumer Groups** | `MessageConsumer` uses `kafka-demo-group`; readers use unique UUID-based groups |
| **Dead Letter Queue** | `@RetryableTopic` with `@DltHandler` — failed messages routed to `demo-topic.DLT` |
| **Offset Management** | `MessageConsumer` uses `latest`; `TopicReaderConsumer` uses `earliest` with random group ID |
| **KRaft Mode** | Kafka runs without Zookeeper (Kafka 4.x) |
| **ProducerListener** | Centralised logging for all send successes and failures |
| **Exactly-Once Semantics** | `acks=all` + idempotence + `read_committed` isolation |

---

## 🐳 Docker Compose

The `docker-compose.yml` starts a single-node Kafka cluster in KRaft mode:

```yaml
services:
  kafka:
    image: apache/kafka:4.2.0
    ports:
      - "9092:9092"
```

Data is persisted in a named Docker volume `kafka-data`.

---

## 🛠️ Tech Stack

- **Java 17+**
- **Spring Boot 3.x**
- **Spring Kafka**
- **Apache Kafka 4.2.0** (via Docker)
- **Lombok**
- **Gradle**

