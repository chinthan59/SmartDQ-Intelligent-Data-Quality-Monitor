from kafka import KafkaConsumer
import pandas as pd
import json

def consume_kafka(topic="smartdq_stream", bootstrap="localhost:9092", batch_size=50):
    """Consume streaming data from Kafka topic."""
    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=[bootstrap],
        auto_offset_reset='latest',
        enable_auto_commit=True,
        value_deserializer=lambda x: json.loads(x.decode('utf-8'))
    )
    batch = []
    for msg in consumer:
        batch.append(msg.value)
        if len(batch) >= batch_size:
            yield pd.DataFrame(batch)
            batch.clear()
