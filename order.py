import json
import uuid

from confluent_kafka import KafkaException, Producer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "orders"

producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})


def delivery_report(err, msg):
    """Called once Kafka reports the result of a message delivery."""
    if err is not None:
        print(f"❌ Delivery failed: {err}")
        return

    delivered_value = msg.value().decode("utf-8")
    print(f"✅ Delivered order event: {delivered_value}")
    print(
        f"📍 Topic: {msg.topic()} | "
        f"Partition: {msg.partition()} | "
        f"Offset: {msg.offset()}"
    )


def main():
    order = {
        "order_id": str(uuid.uuid4()),
        "user": "lara",
        "client_id": "client-1001",
        "venue": "Bellandur",
        "item": "frozen yogurt",
        "quantity": 10,
        "simulate_rejection": False,
    }

    value = json.dumps(order).encode("utf-8")

    try:
        producer.produce(
            topic=TOPIC,
            key=order["order_id"],
            value=value,
            callback=delivery_report,
        )
        # Serve delivery callbacks and wait for outstanding messages.
        remaining = producer.flush(timeout=10)
        if remaining:
            raise TimeoutError(f"{remaining} message(s) were not delivered before timeout")
    except (KafkaException, BufferError, TimeoutError) as exc:
        print(f"❌ Producer error: {exc}")
        raise


if __name__ == "__main__":
    main()
