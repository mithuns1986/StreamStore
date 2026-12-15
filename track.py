import json
import logging
import os
import time

from confluent_kafka import Consumer, KafkaException
from prometheus_client import Counter, Histogram, start_http_server

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "orders")
METRICS_PORT = int(os.getenv("METRICS_PORT", "8000"))

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
logger = logging.getLogger("streamstore-consumer")

ORDERS_RECEIVED = Counter("streamstore_orders_received_total", "Order messages received")
ORDERS_PROCESSED = Counter("streamstore_orders_processed_total", "Orders successfully processed")
BUSINESS_REJECTIONS = Counter(
    "streamstore_business_rejections_total",
    "Orders rejected by business validation",
    ["venue", "reason"],
)
PROCESSING_FAILURES = Counter(
    "streamstore_processing_failures_total",
    "Orders that failed due to technical processing errors",
    ["stage"],
)
POLL_ERRORS = Counter("streamstore_kafka_poll_errors_total", "Kafka consumer poll errors")
PROCESSING_SECONDS = Histogram(
    "streamstore_order_processing_seconds",
    "Time spent processing an order",
    buckets=(0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10),
)


def validate_order(order):
    """Demo business validation; these are not infrastructure failures."""
    venue = order.get("venue", "unknown")
    if not order.get("order_id") or not order.get("client_id"):
        return False, "missing_required_fields"
    if order.get("quantity", 0) <= 0:
        return False, "invalid_quantity"
    # Deterministic demo rule to make venue rejection analytics observable.
    if venue == "Marathahalli" and order.get("simulate_rejection", False):
        return False, "venue_business_rule"
    return True, "accepted"


def process_order(order):
    ORDERS_RECEIVED.inc()
    started = time.monotonic()
    venue = str(order.get("venue", "unknown"))
    try:
        valid, reason = validate_order(order)
        if not valid:
            BUSINESS_REJECTIONS.labels(venue=venue, reason=reason).inc()
            logger.warning("Business rejection order_id=%s venue=%s reason=%s",
                           order.get("order_id"), venue, reason)
            return

        # Placeholder for durable persistence and downstream venue execution.
        # The next milestone replaces this with PostgreSQL-backed processing.
        ORDERS_PROCESSED.inc()
        logger.info("Processed order_id=%s venue=%s client_id=%s",
                    order.get("order_id"), venue, order.get("client_id"))
    except Exception:
        PROCESSING_FAILURES.labels(stage="order_processing").inc()
        logger.exception("Technical processing failure order_id=%s", order.get("order_id"))
    finally:
        PROCESSING_SECONDS.observe(time.monotonic() - started)


def main():
    start_http_server(METRICS_PORT)
    logger.info("Prometheus metrics listening on port %s", METRICS_PORT)

    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": "order-tracker",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    })
    consumer.subscribe([TOPIC])
    logger.info("Subscribed to Kafka topic %s", TOPIC)

    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                POLL_ERRORS.inc()
                logger.error("Kafka consumer error: %s", msg.error())
                continue
            try:
                order = json.loads(msg.value().decode("utf-8"))
                process_order(order)
            except (UnicodeDecodeError, json.JSONDecodeError):
                PROCESSING_FAILURES.labels(stage="deserialization").inc()
                logger.exception("Invalid JSON message topic=%s partition=%s offset=%s",
                                 msg.topic(), msg.partition(), msg.offset())
    except KeyboardInterrupt:
        logger.info("Stopping consumer")
    except KafkaException:
        logger.exception("Kafka failure")
        raise
    finally:
        consumer.close()
        logger.info("Consumer closed")


if __name__ == "__main__":
    main()
