"""
Synthetic Transaction Producer
===============================
Generates realistic credit card transactions and publishes them
to a Kafka topic. Simulates 50 users with distinct spending profiles.

Each user has a "persona" that defines their normal behavior:
- Typical spending categories and amounts
- Geographic home base
- Active hours and frequency

~2-5% of transactions are injected as fraud with detectable patterns:
- Unusually large amounts (amount spike)
- Rapid-fire transactions (card testing)
- Geographically distant purchases (impossible travel)
- Purchases in unusual categories for that user
"""

import json
import os
import random
import time
from datetime import datetime, timedelta
from dataclasses import dataclass, field, asdict

from kafka import KafkaProducer

# ============================================================
# Configuration
# ============================================================
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "transactions")
TPS = float(os.getenv("TRANSACTIONS_PER_SECOND", "5"))

NUM_USERS = 50
FRAUD_RATE = 0.03  # 3% of transactions are fraudulent

CATEGORIES = [
    "grocery_pos", "gas_transport", "home", "shopping_pos",
    "food_dining", "entertainment", "health_fitness",
    "travel", "kids_pets", "misc_pos",
]

# ============================================================
# User Persona
# ============================================================
@dataclass
class UserPersona:
    cc_num: str
    name: str
    home_lat: float
    home_long: float
    typical_categories: list
    avg_amount: float
    amount_std: float
    active_hours: tuple  # (start, end)
    avg_txns_per_day: float
    last_txn_time: datetime = None
    last_lat: float = 0.0
    last_long: float = 0.0
    txn_count: int = 0

    def __post_init__(self):
        self.last_lat = self.home_lat
        self.last_long = self.home_long
        self.last_txn_time = datetime.now()


def generate_users(n: int) -> list[UserPersona]:
    """Generate n user personas with distinct spending profiles."""
    users = []
    first_names = [
        "Alice", "Bob", "Carol", "Dave", "Eve", "Frank", "Grace",
        "Hank", "Iris", "Jack", "Karen", "Leo", "Mia", "Nick",
        "Olivia", "Pete", "Quinn", "Rosa", "Sam", "Tina",
    ]
    last_names = [
        "Smith", "Johnson", "Williams", "Brown", "Jones", "Garcia",
        "Miller", "Davis", "Wilson", "Moore", "Taylor", "Anderson",
    ]

    for i in range(n):
        # Random US-ish coordinates
        lat = random.uniform(25.0, 48.0)
        long = random.uniform(-122.0, -73.0)

        # Each user has 2-4 typical categories
        n_cats = random.randint(2, 4)
        typical = random.sample(CATEGORIES, n_cats)

        # Spending profile
        avg_amt = random.uniform(15, 200)
        amt_std = avg_amt * random.uniform(0.3, 0.8)

        # Active hours (e.g., 8-22 for a daytime person, 18-4 for a night owl)
        start_h = random.choice([6, 7, 8, 9, 10, 17, 18])
        end_h = (start_h + random.randint(10, 16)) % 24

        users.append(UserPersona(
            cc_num=f"4{random.randint(100_000_000_000, 999_999_999_999)}",
            name=f"{random.choice(first_names)} {random.choice(last_names)}",
            home_lat=lat,
            home_long=long,
            typical_categories=typical,
            avg_amount=avg_amt,
            amount_std=amt_std,
            active_hours=(start_h, end_h),
            avg_txns_per_day=random.uniform(1, 5),
        ))

    return users


# ============================================================
# Transaction Generation
# ============================================================
def generate_normal_transaction(user: UserPersona) -> dict:
    """Generate a transaction consistent with user's profile."""
    now = datetime.now()

    # Amount: normal distribution around user's average
    amount = max(0.50, random.gauss(user.avg_amount, user.amount_std))

    # Category: usually from their typical set
    if random.random() < 0.85:
        category = random.choice(user.typical_categories)
    else:
        category = random.choice(CATEGORIES)

    # Location: near home (within ~30 km)
    lat = user.home_lat + random.gauss(0, 0.1)
    long = user.home_long + random.gauss(0, 0.1)

    user.last_txn_time = now
    user.last_lat = lat
    user.last_long = long
    user.txn_count += 1

    return {
        "cc_num": user.cc_num,
        "name": user.name,
        "trans_time": now.isoformat(),
        "amt": round(amount, 2),
        "category": category,
        "lat": round(lat, 4),
        "long": round(long, 4),
        "is_fraud": 0,
        "fraud_type": None,
    }


def generate_fraud_transaction(user: UserPersona) -> dict:
    """Generate a fraudulent transaction that deviates from the user's profile."""
    now = datetime.now()
    fraud_type = random.choice(["amount_spike", "card_testing", "geo_anomaly", "category_anomaly"])

    if fraud_type == "amount_spike":
        # 5-20x the user's normal spending
        amount = user.avg_amount * random.uniform(5, 20)
        category = random.choice(["shopping_pos", "travel", "entertainment"])
        lat = user.home_lat + random.gauss(0, 0.1)
        long = user.home_long + random.gauss(0, 0.1)

    elif fraud_type == "card_testing":
        # Very small amounts, rapid succession
        amount = random.uniform(0.50, 5.00)
        category = random.choice(CATEGORIES)
        lat = user.home_lat + random.gauss(0, 0.5)
        long = user.home_long + random.gauss(0, 0.5)

    elif fraud_type == "geo_anomaly":
        # Transaction far from home (500-3000 km away)
        amount = max(1.0, random.gauss(user.avg_amount * 2, user.amount_std))
        category = random.choice(["travel", "shopping_pos", "food_dining"])
        lat = user.home_lat + random.uniform(-15, 15)
        long = user.home_long + random.uniform(-20, 20)

    else:  # category_anomaly
        # Unusual category + slightly elevated amount
        unusual_cats = [c for c in CATEGORIES if c not in user.typical_categories]
        amount = user.avg_amount * random.uniform(2, 5)
        category = random.choice(unusual_cats) if unusual_cats else random.choice(CATEGORIES)
        lat = user.home_lat + random.gauss(0, 0.2)
        long = user.home_long + random.gauss(0, 0.2)

    user.last_txn_time = now
    user.last_lat = lat
    user.last_long = long
    user.txn_count += 1

    return {
        "cc_num": user.cc_num,
        "name": user.name,
        "trans_time": now.isoformat(),
        "amt": round(amount, 2),
        "category": category,
        "lat": round(lat, 4),
        "long": round(long, 4),
        "is_fraud": 1,
        "fraud_type": fraud_type,
    }


# ============================================================
# Kafka Producer
# ============================================================
def create_producer() -> KafkaProducer:
    """Create Kafka producer with retry logic."""
    for attempt in range(30):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
            )
            print(f"Connected to Kafka at {KAFKA_SERVERS}")
            return producer
        except Exception as e:
            print(f"Kafka not ready (attempt {attempt + 1}/30): {e}")
            time.sleep(2)

    raise ConnectionError(f"Could not connect to Kafka at {KAFKA_SERVERS}")


def main():
    print("=" * 60)
    print("FRAUD DETECTION — Transaction Producer")
    print("=" * 60)
    print(f"Kafka: {KAFKA_SERVERS}")
    print(f"Topic: {TOPIC}")
    print(f"Rate: {TPS} transactions/sec")
    print(f"Users: {NUM_USERS}")
    print(f"Fraud rate: {FRAUD_RATE:.0%}")
    print("=" * 60)

    producer = create_producer()
    users = generate_users(NUM_USERS)

    txn_count = 0
    fraud_count = 0
    start_time = time.time()

    try:
        while True:
            # Pick a random user
            user = random.choice(users)

            # Decide if this is fraud
            if random.random() < FRAUD_RATE:
                txn = generate_fraud_transaction(user)
                fraud_count += 1
            else:
                txn = generate_normal_transaction(user)

            # Publish to Kafka, keyed by cc_num for partition locality
            producer.send(TOPIC, key=txn["cc_num"], value=txn)
            txn_count += 1

            # Log every 50 transactions
            if txn_count % 50 == 0:
                elapsed = time.time() - start_time
                actual_tps = txn_count / elapsed
                print(
                    f"[{datetime.now().strftime('%H:%M:%S')}] "
                    f"Sent: {txn_count:,} | "
                    f"Fraud: {fraud_count} ({fraud_count/txn_count:.1%}) | "
                    f"Rate: {actual_tps:.1f} txn/s"
                )

            # Throttle to target TPS
            time.sleep(1.0 / TPS)

    except KeyboardInterrupt:
        print(f"\nStopped. Sent {txn_count:,} transactions ({fraud_count} fraud).")
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
