import json, random, time, uuid
from datetime import datetime, timezone
from confluent_kafka import Producer

BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "raw-orders"
EVENTS_PER_SECOND = 50

CATEGORIES = ["Electronics", "Clothing", "Home", "Sports", "Books", "Beauty"]
REGIONS = ["us-east", "us-west", "eu-central", "ap-south", "ap-east"]
STATUSES = ["placed", "paid", "shipped", "cancelled"]
PAYMENT_METHODS = ["credit_card", "debit_card", "paypal", "crypto", "buy_now_pay_later"]
STATUS_WEIGHTS = [0.4, 0.35, 0.2, 0.05]

def _delivery_report(err, msg):
    if err:
        print(f"[ERROR] Delivery failed: {err}")

def _generate_order():
    category = random.choice(CATEGORIES)
    unit_price = round(random.uniform(5.0, 1500.0), 2)
    discount = round(random.uniform(0, 0.4), 2) if random.random() < 0.3 else 0.0
    return {
        "order_id": str(uuid.uuid4()),
        "user_id": f"user_{random.randint(1, 50_000):05d}",
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "status": random.choices(STATUSES, weights=STATUS_WEIGHTS)[0],
        "category": category,
        "product_id": f"prod_{category[:3].lower()}_{random.randint(1, 10_000):05d}",
        "quantity": random.randint(1, 10),
        "unit_price": unit_price,
        "discount_pct": discount,
        "region": random.choice(REGIONS),
        "payment_method": random.choices(PAYMENT_METHODS, weights=[0.4, 0.25, 0.2, 0.05, 0.1])[0],
    }

def main():
    producer = Producer({"bootstrap.servers": BOOTSTRAP_SERVERS})
    print(f"Producing ~{EVENTS_PER_SECOND} events/sec to '{TOPIC}'. Ctrl+C to stop.")
    try:
        while True:
            batch_start = time.time()
            for _ in range(EVENTS_PER_SECOND):
                order = _generate_order()
                producer.produce(TOPIC, key=order["order_id"].encode(),
                                 value=json.dumps(order).encode(), callback=_delivery_report)
            producer.poll(0)
            time.sleep(max(0, 1.0 - (time.time() - batch_start)))
    except KeyboardInterrupt:
        producer.flush()

if __name__ == "__main__":
    main()