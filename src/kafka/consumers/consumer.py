import json
import os
import time
from datetime import datetime, timezone
from confluent_kafka import Consumer, KafkaError
import boto3
from botocore.client import Config


s3_client = boto3.client(
    's3',
    endpoint_url=os.getenv('MINIO_ENDPOINT', 'http://minio:9000'),
    aws_access_key_id=os.getenv('MINIO_ACCESS_KEY'),
    aws_secret_access_key=os.getenv('MINIO_SECRET_KEY'),
    config=Config(signature_version='s3v4'),
    region_name='us-east-1'
)

BUCKET_NAME = os.getenv('MINIO_BUCKET')

QUOTES_TOPIC = os.getenv('KAFKA_TOPIC_DATA')
PROFILES_TOPIC = os.getenv('KAFKA_TOPIC_PROFILES')

# Where each topic's batches land in the bucket — separate prefixes,
# not separate buckets, so downstream Airflow/bronze logic can stay
# structurally similar for both.
TOPIC_PREFIX_MAP = {
    QUOTES_TOPIC: "quotes/",
    PROFILES_TOPIC: "profiles/",
}

conf = {
    'bootstrap.servers': os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'kafka:9092'),
    'group.id': 'stock-data-to-minio',
    'auto.offset.reset': 'earliest',
    'enable.auto.commit': False
}

consumer = Consumer(conf)
consumer.subscribe([QUOTES_TOPIC, PROFILES_TOPIC])

BATCH_SIZE = 50
BATCH_TIMEOUT_SEC = 30


def ensure_bucket():
    existing = [b['Name'] for b in s3_client.list_buckets()['Buckets']]
    if BUCKET_NAME not in existing:
        s3_client.create_bucket(Bucket=BUCKET_NAME)
        print(f"Created bucket: {BUCKET_NAME}")


def write_batch_to_minio(topic: str, messages: list):
    if not messages:
        return

    prefix = TOPIC_PREFIX_MAP.get(topic, "unknown/")
    now = datetime.now(timezone.utc)
    key = (
        f"{prefix}year={now.year}/month={now.month:02d}/day={now.day:02d}/"
        f"hour={now.hour:02d}/batch_{now.strftime('%Y%m%dT%H%M%S')}.json"
    )

    body = "\n".join(json.dumps(msg) for msg in messages).encode('utf-8')

    s3_client.put_object(
        Bucket=BUCKET_NAME,
        Key=key,
        Body=body,
        ContentType='application/json'
    )
    print(f"Wrote {len(messages)} messages to s3://{BUCKET_NAME}/{key}")


def run():
    ensure_bucket()

    # Separate buffers per topic — a quote batch and a profile batch
    # flush independently, since they have very different volumes/cadences.
    buffers = {QUOTES_TOPIC: [], PROFILES_TOPIC: []}
    last_flush = {QUOTES_TOPIC: time.time(), PROFILES_TOPIC: time.time()}

    def flush_if_needed(topic: str, force: bool = False):
        buf = buffers[topic]
        timed_out = (time.time() - last_flush[topic]) >= BATCH_TIMEOUT_SEC
        if buf and (force or len(buf) >= BATCH_SIZE or timed_out):
            write_batch_to_minio(topic, buf)
            consumer.commit()
            buffers[topic] = []
            last_flush[topic] = time.time()

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                for topic in buffers:
                    flush_if_needed(topic)
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                print(f"Consumer error: {msg.error()}")
                continue

            topic = msg.topic()
            value = json.loads(msg.value().decode('utf-8'))
            buffers[topic].append(value)
            flush_if_needed(topic)

    except KeyboardInterrupt:
        print("Shutting down consumer...")
    finally:
        for topic in buffers:
            flush_if_needed(topic, force=True)
        consumer.close()


if __name__ == "__main__":
    run()