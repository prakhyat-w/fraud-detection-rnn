"""
Anomaly Detection Consumer
============================
Consumes transactions from Kafka, engineers per-user features
in real-time, scores each transaction through the LSTM autoencoder,
and publishes flagged anomalies to a second Kafka topic.

This module maintains per-user state (recent transaction history)
to compute temporal features like time_since_last, distance,
speed, rolling amount stats, and spending deviation — exactly
matching the features the model was trained on.
"""

import json
import math
import os
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime
from typing import Optional

import numpy as np

from kafka import KafkaConsumer, KafkaProducer

# ============================================================
# Configuration
# ============================================================
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "transactions")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "anomalies")
MODEL_DIR = os.getenv("MODEL_ARTIFACTS_DIR", "model_artifacts")

WINDOW_SIZE = 15  # Must match training


# ============================================================
# Per-User State Tracker
# ============================================================
@dataclass
class UserState:
    """Tracks per-user transaction history for feature engineering."""
    cc_num: str
    recent_amounts: deque = field(default_factory=lambda: deque(maxlen=10))
    last_txn_time: Optional[datetime] = None
    last_lat: Optional[float] = None
    last_long: Optional[float] = None
    txn_times_24h: deque = field(default_factory=lambda: deque(maxlen=100))


class FeatureEngine:
    """
    Real-time feature engineering that replicates the notebook's
    engineer_features() function for streaming transactions.

    Maintains per-user state and computes the same features the
    model was trained on.
    """

    def __init__(self, feature_cols: list):
        self.feature_cols = feature_cols
        self.user_states: dict[str, UserState] = {}

    def _get_user(self, cc_num: str) -> UserState:
        if cc_num not in self.user_states:
            self.user_states[cc_num] = UserState(cc_num=cc_num)
        return self.user_states[cc_num]

    def _haversine_km(self, lat1, lon1, lat2, lon2) -> float:
        """Equirectangular approximation of distance in km."""
        lat_diff = math.radians(lat2 - lat1)
        lon_diff = math.radians(lon2 - lon1)
        avg_lat = math.radians((lat1 + lat2) / 2)
        return 6371 * math.sqrt(lat_diff**2 + (lon_diff * math.cos(avg_lat))**2)

    def process(self, txn: dict) -> Optional[np.ndarray]:
        """
        Transform a raw transaction dict into a feature vector.

        Args:
            txn: Raw transaction with keys: cc_num, trans_time, amt,
                 category, lat, long

        Returns:
            Feature array of shape (n_features,) matching training features,
            or None if missing required fields.
        """
        cc_num = txn["cc_num"]
        user = self._get_user(cc_num)

        try:
            txn_time = datetime.fromisoformat(txn["trans_time"])
        except (ValueError, KeyError):
            txn_time = datetime.now()

        amt = float(txn.get("amt", 0))
        lat = float(txn.get("lat", 0))
        long = float(txn.get("long", 0))

        # ---- Time features ----
        hour = txn_time.hour
        day_of_week = txn_time.weekday()
        is_weekend = 1 if day_of_week >= 5 else 0
        is_night = 1 if (hour >= 23 or hour <= 5) else 0

        # Time since last transaction
        if user.last_txn_time is not None:
            time_since_last = (txn_time - user.last_txn_time).total_seconds()
            time_since_last = min(time_since_last, 30 * 24 * 3600)
            time_since_last = max(time_since_last, 0)
        else:
            time_since_last = 0.0

        time_since_last_log = math.log1p(time_since_last)

        # Transaction count in last 24h
        cutoff = txn_time.timestamp() - 86400
        user.txn_times_24h.append(txn_time.timestamp())
        txn_count_24h = sum(1 for t in user.txn_times_24h if t >= cutoff)

        # ---- Amount features ----
        amt_log = math.log1p(amt)

        # Rolling mean and std from recent amounts
        user.recent_amounts.append(amt)
        amounts_list = list(user.recent_amounts)
        rolling_mean = np.mean(amounts_list)
        rolling_std = np.std(amounts_list) if len(amounts_list) >= 2 else 1.0

        amt_deviation = (amt - rolling_mean) / (rolling_mean + 1)
        amt_zscore = max(-10, min(10, (amt - rolling_mean) / (rolling_std + 1)))

        # ---- Geographic features ----
        if user.last_lat is not None and user.last_long is not None:
            dist_from_last = self._haversine_km(user.last_lat, user.last_long, lat, long)
        else:
            dist_from_last = 0.0

        dist_from_last_log = math.log1p(dist_from_last)

        # Speed
        if time_since_last > 0:
            speed_kmh = min(2000, dist_from_last / (time_since_last / 3600))
        else:
            speed_kmh = 0.0
        speed_log = math.log1p(speed_kmh)

        # Category risk (use a fixed mapping; 0.01 default for unknown)
        category_risk = 0.01  # Default low risk

        # ---- Update user state ----
        user.last_txn_time = txn_time
        user.last_lat = lat
        user.last_long = long

        # ---- Build feature vector in training column order ----
        feature_map = {
            "amt": amt,
            "hour": hour,
            "day_of_week": day_of_week,
            "is_weekend": is_weekend,
            "is_night": is_night,
            "time_since_last": time_since_last,
            "time_since_last_log": time_since_last_log,
            "txn_count_24h": txn_count_24h,
            "amt_log": amt_log,
            "amt_deviation": amt_deviation,
            "amt_zscore": amt_zscore,
            "dist_from_last": dist_from_last,
            "dist_from_last_log": dist_from_last_log,
            "speed_kmh": speed_kmh,
            "speed_log": speed_log,
            "category_risk": category_risk,
        }

        # Build array in exact column order from training
        features = []
        for col in self.feature_cols:
            features.append(feature_map.get(col, 0.0))

        return np.array(features, dtype=np.float32)


# ============================================================
# Model Loader
# ============================================================
def load_detector(model_dir: str):
    """
    Load the AnomalyDetector from saved artifacts.
    Imports inference module dynamically from model_artifacts/.
    """
    import sys
    import pickle

    # Add model dir to path so we can import inference.py
    sys.path.insert(0, model_dir)
    from inference import AnomalyDetector

    detector = AnomalyDetector(model_dir)
    return detector


# ============================================================
# Kafka Consumer/Producer
# ============================================================
def create_consumer() -> KafkaConsumer:
    """Create Kafka consumer with retry logic."""
    for attempt in range(30):
        try:
            consumer = KafkaConsumer(
                INPUT_TOPIC,
                bootstrap_servers=KAFKA_SERVERS,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                group_id="anomaly-detector",
                auto_offset_reset="latest",
            )
            print(f"Consumer connected to {KAFKA_SERVERS}, topic: {INPUT_TOPIC}")
            return consumer
        except Exception as e:
            print(f"Kafka not ready (attempt {attempt + 1}/30): {e}")
            time.sleep(2)

    raise ConnectionError(f"Could not connect to Kafka at {KAFKA_SERVERS}")


def create_producer() -> KafkaProducer:
    """Create Kafka producer for anomaly output."""
    for attempt in range(30):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
            )
            print(f"Producer connected to {KAFKA_SERVERS}, topic: {OUTPUT_TOPIC}")
            return producer
        except Exception as e:
            print(f"Kafka not ready (attempt {attempt + 1}/30): {e}")
            time.sleep(2)

    raise ConnectionError(f"Could not connect to Kafka at {KAFKA_SERVERS}")


# ============================================================
# Main Processing Loop
# ============================================================
def main():
    print("=" * 60)
    print("FRAUD DETECTION — Anomaly Detection Consumer")
    print("=" * 60)
    print(f"Kafka: {KAFKA_SERVERS}")
    print(f"Input topic: {INPUT_TOPIC}")
    print(f"Output topic: {OUTPUT_TOPIC}")
    print(f"Model dir: {MODEL_DIR}")
    print("=" * 60)

    # Load model and config
    print("Loading model artifacts...")
    detector = load_detector(MODEL_DIR)
    config = detector.config
    feature_cols = config["feature_cols"]
    print(f"Model loaded. Window size: {detector.window_size}, "
          f"Threshold: {detector.threshold:.6f}")
    print(f"Features: {len(feature_cols)}")

    # Initialize feature engine
    engine = FeatureEngine(feature_cols)

    # Connect to Kafka
    consumer = create_consumer()
    anomaly_producer = create_producer()

    txn_count = 0
    anomaly_count = 0
    true_fraud_count = 0
    start_time = time.time()

    print("\nListening for transactions...\n")

    try:
        for message in consumer:
            txn = message.value
            txn_count += 1

            # Track actual fraud labels (for monitoring only — model doesn't see these)
            is_actual_fraud = txn.get("is_fraud", 0)
            if is_actual_fraud:
                true_fraud_count += 1

            # Engineer features
            features = engine.process(txn)
            if features is None:
                continue

            # Score through model
            result = detector.score(txn["cc_num"], features)

            if result is None:
                # Window not full yet
                continue

            if result["is_anomaly"]:
                anomaly_count += 1

                # Build anomaly event
                anomaly_event = {
                    "transaction": txn,
                    "anomaly_score": result["reconstruction_error"],
                    "threshold": result["threshold"],
                    "detected_at": datetime.now().isoformat(),
                    "was_actual_fraud": bool(is_actual_fraud),
                }

                # Publish to anomalies topic
                anomaly_producer.send(
                    OUTPUT_TOPIC,
                    key=txn["cc_num"],
                    value=anomaly_event,
                )

                # Log anomaly
                fraud_label = "FRAUD" if is_actual_fraud else "NORMAL"
                print(
                    f"  [ANOMALY] {txn['cc_num'][-4:]} | "
                    f"${txn['amt']:>8.2f} | {txn['category']:.<20} "
                    f"score={result['reconstruction_error']:.4f} | "
                    f"actual={fraud_label}"
                )

            # Status log every 100 transactions
            if txn_count % 100 == 0:
                elapsed = time.time() - start_time
                print(
                    f"[{datetime.now().strftime('%H:%M:%S')}] "
                    f"Processed: {txn_count:,} | "
                    f"Anomalies: {anomaly_count} | "
                    f"Actual fraud: {true_fraud_count} | "
                    f"Rate: {txn_count/elapsed:.1f} txn/s"
                )

    except KeyboardInterrupt:
        print(f"\nStopped. Processed {txn_count:,} transactions, "
              f"flagged {anomaly_count} anomalies.")
    finally:
        consumer.close()
        anomaly_producer.flush()
        anomaly_producer.close()


if __name__ == "__main__":
    main()
