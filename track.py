import json

from confluent_kafka import Consumer, KafkaException

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "orders"

consumer = Consumer(
    {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": "order-tracker",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    }
)


def main():
    consumer.subscribe([TOPIC])
    print(f"🟢 Consumer is running and subscribed to topic '{TOPIC}'...")

    try:
        while True:
            msg = consumer.poll(1.0)

            if msg is None:
                continue

            if msg.error():
                print(f"❌ Kafka consumer error: {msg.error()}")
                continue

            try:
                order = json.loads(msg.value().decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError) as exc:
                print(f"❌ Invalid order message at offset {msg.offset()}: {exc}")
                continue

            print(
                f"📦 Received order: {order.get('quantity')} x "
                f"{order.get('item')} from {order.get('user')} "
                f"(order_id={order.get('order_id')})"
            )

    except KeyboardInterrupt:
        print("\n🔴 Stopping consumer...")
    except KafkaException as exc:
        print(f"❌ Kafka error: {exc}")
        raise
    finally:
        consumer.close()
        print("Consumer closed.")


if __name__ == "__main__":
    main()
