import requests
import json
import time
from confluent_kafka import Producer
import os

# ---- Kafka producer config ----
conf = {
    'bootstrap.servers': 'kafka:9092', #internal Docker network address
    'client.id': 'finnhub-producer', #for logging and monitoring
    'acks': 'all', # for strong durability, wait for all replicas to acknowledge
    'linger.ms': 10,  #for batching messages
    'compression.type': 'snappy' # for better throughput
}
producer = Producer(conf)

FINNHUB_API_KEY = os.getenv("FINNHUB_API_KEY")
SYMBOLS = ["AAPL", "MSFT", "GOOGL", "AMZN", "TSLA"]  # your list of symbols
TOPIC_DATA = os.getenv("KAFKA_TOPIC_DATA")
TOPIC_PROFILES = os.getenv("KAFKA_TOPIC_PROFILES")

PROFILE_URL = os.getenv("PROFILE_URL")
BASE_URL = os.getenv("BASE_URL")
QUOTE_INTERVAL_SEC = 10
PROFILE_INTERVAL_SEC = 60 * 60  # once every hour — profile data barely changes, can do once per day or even less frequently

def delivery_report(err, msg):
    if err is not None:
        print(f"Delivery failed for {msg.key()} on {msg.topic()}: {err}")
    else:
        print(f"Delivered {msg.key()} to {msg.topic()} [{msg.partition()}] @ {msg.offset()}")
 
 
def fetch_quote(symbol: str) -> dict:
    params = {"symbol": symbol, "token": FINNHUB_API_KEY}
    response = requests.get(BASE_URL, params=params, timeout=5)
    response.raise_for_status()
    data = response.json()
    data["symbol"] = symbol
    data["fetched_at"] = time.time()
    return data
 
 
def fetch_profile(symbol: str) -> dict:
    params = {"symbol": symbol, "token": FINNHUB_API_KEY}
    response = requests.get(PROFILE_URL, params=params, timeout=5)
    response.raise_for_status()
    data = response.json()
    data["symbol"] = symbol
    data["fetched_at"] = time.time()
    return data
 
 
def produce(topic: str, symbol: str, payload: dict):
    if not symbol:
        print(f"Skipping produce — symbol is None/empty: {payload}")
        return
    producer.produce(
        topic=topic,
        key=symbol.encode('utf-8'),
        value=json.dumps(payload).encode('utf-8'),
        callback=delivery_report
    )
    producer.poll(0)
 
 
def run_quotes_cycle():
    for symbol in SYMBOLS:
        try:
            quote = fetch_quote(symbol)
            produce(TOPIC_DATA, symbol, quote)
        except requests.exceptions.RequestException as e:
            print(f"Failed to fetch quote for {symbol}: {e}")
    producer.flush()
 
 
def run_profiles_cycle():
    for symbol in SYMBOLS:
        try:
            profile = fetch_profile(symbol)
            produce(TOPIC_PROFILES, symbol, profile)
        except requests.exceptions.RequestException as e:
            print(f"Failed to fetch profile for {symbol}: {e}")
    producer.flush()
    print(f"Profile cycle complete for {len(SYMBOLS)} symbols.")
 
 
if __name__ == "__main__":
    last_profile_run = 0.0
 
    while True:
        run_quotes_cycle()
 
        now = time.time()
        if now - last_profile_run >= PROFILE_INTERVAL_SEC:
            run_profiles_cycle()
            last_profile_run = now
 
        time.sleep(QUOTE_INTERVAL_SEC)