"""Write messages to Kafka and wait until the broker has stored them."""

from confluent_kafka import KafkaError, Message, Producer


def make_producer(bootstrap_servers: str) -> Producer:
    return Producer({"bootstrap.servers": bootstrap_servers, "acks": "all"})


def produce_and_wait(
    producer: Producer, topic: str, messages: list[tuple[bytes | None, bytes]], what: str
) -> None:
    """Send (key, value) messages and wait for the broker. Raises RuntimeError if any was not stored."""
    delivery_errors: list[KafkaError] = []

    def on_delivery(err: KafkaError | None, _msg: Message) -> None:
        if err is not None:
            delivery_errors.append(err)

    for key, value in messages:
        producer.produce(topic, key=key, value=value, on_delivery=on_delivery)
    not_delivered = producer.flush(10)
    if not_delivered or delivery_errors:
        raise RuntimeError(f"{what} write failed: {delivery_errors or 'timeout'}")
