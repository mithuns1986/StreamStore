# StreamStore — Python + Apache Kafka Order Streaming

A hands-on event-driven order processing demo using **Python**, **Confluent Kafka Python client**, and **Apache Kafka in KRaft mode**.

The project demonstrates how an order producer publishes JSON events to a Kafka topic and how an independent consumer subscribes to that topic and processes incoming orders.

## Architecture

```mermaid
flowchart LR
    A[order.py<br/>Python Producer] -->|JSON order event| B[(Kafka: orders topic)]
    B -->|Subscribe / poll| C[track.py<br/>Python Consumer]
    C --> D[Console output]
```

## StreamStore 2.0: SRE reliability lab

The project is being extended with Prometheus instrumentation, business rejection metrics, alert rules and a documented SLI/SLO model. See [SLI/SLO/SLA](docs/SLI-SLO-SLA.md) and the [SRE interview runbook](docs/INTERVIEW-RUNBOOK.md). The current consumer exposes metrics on port 8000; Prometheus is exposed on port 9090.

## Technology stack

- Python 3.10+
- Apache Kafka (Confluent Platform image)
- Kafka KRaft mode — no ZooKeeper
- `confluent-kafka` Python client
- Docker Compose
- Prometheus

## Prerequisites

- Docker Desktop or Docker Engine with Docker Compose
- Python 3.10 or newer
- pip

## 1. Start Kafka

Clone the repository and start the Kafka broker:

```bash
git clone https://github.com/mithuns1986/StreamStore.git
cd StreamStore
docker compose up -d
docker compose ps
```

Kafka is exposed to applications running on your local machine at `localhost:9092`.

Check the broker logs if it does not become healthy:

```bash
docker compose logs -f kafka
```

## 2. Create the orders topic

```bash
docker exec -it kafka kafka-topics --create \
  --topic orders \
  --bootstrap-server localhost:9092 \
  --partitions 1 \
  --replication-factor 1
```

If the topic already exists, Kafka reports that it already exists; you can continue.

List topics:

```bash
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

Describe the topic and partitions:

```bash
docker exec -it kafka kafka-topics --describe \
  --topic orders \
  --bootstrap-server localhost:9092
```

## 3. Install the Python dependency

Create and activate a virtual environment.

**Windows PowerShell:**

```powershell
py -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

**Linux / macOS:**

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

## 4. Start the consumer

The consumer exposes Prometheus metrics at http://localhost:8000/metrics. Prometheus is available at http://localhost:9090.

Open terminal 1:

```bash
python track.py
```

Expected startup message:

```text
Consumer is running and subscribed to topic 'orders'...
```

## 5. Publish an order

Open terminal 2:

```bash
python order.py
```

The producer creates a unique order ID, serializes the order as JSON, publishes it to Kafka, and waits for the delivery callback.

Example event:

```json
{
  "order_id": "generated-uuid",
  "user": "lara",
  "item": "frozen yogurt",
  "quantity": 10
}
```

The consumer should print the received order.

## 6. Read events with Kafka console consumer

You can also inspect messages directly from the broker:

```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic orders \
  --from-beginning
```

## How it works

1. The producer creates an order payload and encodes it as UTF-8 JSON.
2. The Kafka producer sends the event to the `orders` topic.
3. The delivery callback reports success or failure, including topic, partition and offset.
4. The consumer joins the `order-tracker` consumer group and subscribes to `orders`.
5. The consumer polls Kafka, decodes each event and prints the order details.
6. The consumer closes cleanly when interrupted with Ctrl+C.

## Configuration notes

- The Compose configuration is intended for local development and a single broker.
- The topic uses one partition and replication factor one; this is not a highly available production configuration.
- The producer and consumer connect to `localhost:9092` because they run on the host. Containers connecting to Kafka should use the Compose service name and an internal listener.
- The consumer group stores offsets in Kafka. With `auto.offset.reset=earliest`, a new group starts at the earliest available offset when no committed offset exists.
- This demo uses a simple JSON payload. Production systems should add schema/version management, validation, retries, dead-letter handling, idempotency and observability.

## Stop Kafka

```bash
docker compose down
```

To also remove the local Kafka data volume (this deletes the broker's stored data):

```bash
docker compose down -v
```

Only run the second command if you intentionally want to reset the local Kafka environment.

## License

MIT.


## 7. Open the Grafana SRE dashboard

Grafana is provisioned automatically with the Prometheus datasource and the StreamStore SRE Overview dashboard.

Start or update the stack:

```powershell
docker compose up -d
docker compose ps
```

Open Grafana at http://localhost:3000 and sign in with the local demo credentials:

- Username: `admin`
- Password: `admin`

Open **Dashboards → StreamStore → StreamStore - SRE Overview**.

The dashboard includes order totals, received/processed throughput, business rejections by venue and reason, p50/p95/p99 processing latency, consumer scrape health, Kafka poll errors and processing success ratio.

**Local learning environment only:** change the default Grafana password before exposing this service beyond your machine. Kafka consumer lag is not yet exported as a Prometheus metric, so it is intentionally not shown as a live dashboard panel in this milestone.
