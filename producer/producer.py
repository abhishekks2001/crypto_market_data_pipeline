import requests
import json
import time
from kafka import KafkaProducer

def create_producer():
    return KafkaProducer(
        bootstrap_servers='localhost:9092',
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all',
        retries=5,
        linger_ms=10
    )

producer = create_producer()


# API 
url = "https://api.coingecko.com/api/v3/coins/markets"

params = {
    "vs_currency": "usd",
    "order": "market_cap_desc",
    "per_page": 100,
    "page": 1
}

def fetch_data():
    retries = 3
    for attempt in range(retries):
        try:
            response = requests.get(url, params=params, timeout=10)

            if response.status_code == 200:
                return response.json()

            elif response.status_code == 429:
                wait_time = (attempt + 1) * 5
                print(f"Rate limited. Retrying in {wait_time}s...")
                time.sleep(wait_time)

            else:
                print(f"Error: {response.status_code}")
                time.sleep(5)

        except Exception as e:
            print("API Error:", e)
            time.sleep(5)

    return None


while True:
    try:
        data = fetch_data()

        if not data or not isinstance(data, list):
            print("Invalid API response")
            time.sleep(10)
            continue

        for coin in data:
            if not coin.get("id") or not coin.get("current_price"):
                continue

            event = {
                "coin_id": coin.get("id"),
                "symbol": coin.get("symbol"),
                "name": coin.get("name"),
                "price": coin.get("current_price"),
                "market_cap": coin.get("market_cap"),
                "volume": coin.get("total_volume"),
                "rank": coin.get("market_cap_rank"),
                "timestamp": coin.get("last_updated")
            }

            future = producer.send("crypto_market_updates", event)

            # Delivery check
            try:
                record_metadata = future.get(timeout=10)
                print(f"Sent to {record_metadata.topic} partition {record_metadata.partition}")
            except Exception as e:
                print("Delivery failed:", e)

        producer.flush()
        time.sleep(10)

    except Exception as e:
        print("Producer Error:", e)
        time.sleep(10)