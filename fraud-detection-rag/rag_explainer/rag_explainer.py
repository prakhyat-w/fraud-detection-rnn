"""
RAG Explainability Service
============================
Consumes flagged anomalies from Kafka, retrieves similar historical
fraud cases from ChromaDB, and generates human-readable explanations
using a local LLM via Ollama.

Pipeline:
  anomalies topic → retrieve similar cases → LLM explanation → explained_anomalies topic
"""

import json
import os
import time
from datetime import datetime
from pathlib import Path

import chromadb
import requests
from kafka import KafkaConsumer, KafkaProducer

# ============================================================
# Configuration
# ============================================================
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
INPUT_TOPIC = os.getenv("INPUT_TOPIC", "anomalies")
OUTPUT_TOPIC = os.getenv("OUTPUT_TOPIC", "explained_anomalies")
OLLAMA_URL = os.getenv("OLLAMA_URL", "http://ollama:11434")
OLLAMA_MODEL = os.getenv("OLLAMA_MODEL", "phi3:mini")
CHROMA_DIR = os.getenv("CHROMA_DIR", "/app/chroma_data")
SEED_CASES_PATH = os.getenv("SEED_CASES_PATH", "/app/seed_cases.json")
TOP_K = 3  # Number of similar cases to retrieve


# ============================================================
# ChromaDB Vector Store
# ============================================================
class FraudCaseStore:
    """
    Vector store of historical fraud cases.
    Uses ChromaDB's built-in embedding (all-MiniLM-L6-v2 via onnx).
    """

    def __init__(self, persist_dir: str):
        self.client = chromadb.PersistentClient(path=persist_dir)
        self.collection = self.client.get_or_create_collection(
            name="fraud_cases",
            metadata={"hnsw:space": "cosine"},
        )
        print(f"ChromaDB initialized at {persist_dir}")
        print(f"Collection 'fraud_cases': {self.collection.count()} documents")

    def seed(self, cases_path: str):
        """Load historical fraud cases from JSON into the vector store."""
        if self.collection.count() > 0:
            print(f"Collection already seeded ({self.collection.count()} cases). Skipping.")
            return

        with open(cases_path) as f:
            cases = json.load(f)

        ids = []
        documents = []
        metadatas = []

        for case in cases:
            ids.append(case["id"])
            # Combine description + indicators for richer embedding
            doc = f"Fraud type: {case['type']}. {case['description']} Key indicators: {case['indicators']}"
            documents.append(doc)
            metadatas.append({
                "type": case["type"],
                "indicators": case["indicators"],
            })

        self.collection.add(
            ids=ids,
            documents=documents,
            metadatas=metadatas,
        )
        print(f"Seeded {len(cases)} historical fraud cases into ChromaDB.")

    def query(self, transaction_description: str, top_k: int = 3) -> list[dict]:
        """
        Retrieve the most similar historical fraud cases.

        Args:
            transaction_description: Text description of the flagged transaction
            top_k: Number of cases to retrieve

        Returns:
            List of dicts with 'document', 'metadata', 'distance'
        """
        results = self.collection.query(
            query_texts=[transaction_description],
            n_results=top_k,
        )

        cases = []
        for i in range(len(results["ids"][0])):
            cases.append({
                "id": results["ids"][0][i],
                "document": results["documents"][0][i],
                "metadata": results["metadatas"][0][i],
                "distance": results["distances"][0][i],
            })

        return cases


# ============================================================
# Transaction Description Builder
# ============================================================
def build_transaction_description(anomaly_event: dict) -> str:
    """
    Convert a raw anomaly event into a natural language description
    for vector similarity search.
    """
    txn = anomaly_event.get("transaction", {})
    score = anomaly_event.get("anomaly_score", 0)

    amt = txn.get("amt", 0)
    category = txn.get("category", "unknown")
    hour = datetime.fromisoformat(txn.get("trans_time", datetime.now().isoformat())).hour
    cc_last4 = str(txn.get("cc_num", ""))[-4:]

    parts = [f"Transaction of ${amt:.2f} in {category} category."]

    # Time context
    if hour >= 23 or hour <= 5:
        parts.append(f"Transaction occurred at {hour}:00, late at night.")
    elif hour >= 6 and hour <= 9:
        parts.append(f"Transaction occurred in the early morning at {hour}:00.")

    # Amount context
    if amt > 500:
        parts.append("The amount is significantly above typical consumer spending.")
    elif amt < 5:
        parts.append("The amount is very small, consistent with card testing patterns.")

    # Score context
    parts.append(f"Anomaly score: {score:.4f} (higher = more unusual).")

    # Fraud type if available from producer
    fraud_type = txn.get("fraud_type")
    if fraud_type:
        type_descriptions = {
            "amount_spike": "The transaction amount is much higher than the user's historical average.",
            "card_testing": "Multiple small transactions in rapid succession suggest card validation.",
            "geo_anomaly": "The transaction location is far from the user's typical geographic area.",
            "category_anomaly": "The spending category is unusual for this user's established pattern.",
        }
        parts.append(type_descriptions.get(fraud_type, ""))

    return " ".join(parts)


# ============================================================
# Ollama LLM
# ============================================================
def wait_for_ollama(url: str, model: str, max_retries: int = 60):
    """Wait for Ollama to be ready and pull the model if needed."""
    print(f"Waiting for Ollama at {url}...")

    for attempt in range(max_retries):
        try:
            resp = requests.get(f"{url}/api/tags", timeout=5)
            if resp.status_code == 200:
                print(f"Ollama is ready.")
                # Check if model is available
                models = [m["name"] for m in resp.json().get("models", [])]
                if not any(model in m for m in models):
                    print(f"Pulling model '{model}'... (this may take a few minutes)")
                    pull_resp = requests.post(
                        f"{url}/api/pull",
                        json={"name": model},
                        timeout=600,
                    )
                    if pull_resp.status_code == 200:
                        print(f"Model '{model}' pulled successfully.")
                    else:
                        print(f"Warning: Model pull returned {pull_resp.status_code}")
                else:
                    print(f"Model '{model}' already available.")
                return
        except requests.exceptions.ConnectionError:
            pass
        except Exception as e:
            print(f"Ollama check error: {e}")

        if attempt % 10 == 0:
            print(f"  Still waiting for Ollama... (attempt {attempt + 1}/{max_retries})")
        time.sleep(5)

    raise ConnectionError(f"Ollama not available at {url} after {max_retries} attempts")


def generate_explanation(
    url: str,
    model: str,
    transaction_desc: str,
    similar_cases: list[dict],
) -> str:
    """
    Generate a human-readable fraud explanation using Ollama.

    Args:
        url: Ollama API base URL
        model: Model name (e.g., 'phi3:mini')
        transaction_desc: Description of the flagged transaction
        similar_cases: Retrieved historical cases from ChromaDB

    Returns:
        LLM-generated explanation string
    """
    # Build context from retrieved cases
    cases_context = ""
    for i, case in enumerate(similar_cases, 1):
        cases_context += f"\nCase {i} (similarity: {1 - case['distance']:.2f}):\n"
        cases_context += f"  {case['document']}\n"

    prompt = f"""You are a fraud analyst assistant. A transaction has been flagged as potentially fraudulent by our anomaly detection system.

FLAGGED TRANSACTION:
{transaction_desc}

SIMILAR HISTORICAL FRAUD CASES:
{cases_context}

Based on the flagged transaction and the similar historical cases, provide a concise explanation (2-3 sentences) of:
1. Why this transaction is suspicious
2. What type of fraud it most likely represents
3. What action should be taken

Be specific and reference the transaction details. Keep it brief and actionable."""

    try:
        resp = requests.post(
            f"{url}/api/generate",
            json={
                "model": model,
                "prompt": prompt,
                "stream": False,
                "options": {
                    "temperature": 0.3,
                    "num_predict": 200,
                },
            },
            timeout=60,
        )

        if resp.status_code == 200:
            return resp.json().get("response", "Unable to generate explanation.")
        else:
            return f"LLM error (status {resp.status_code})"

    except requests.exceptions.Timeout:
        return "Explanation generation timed out."
    except Exception as e:
        return f"Explanation error: {str(e)}"


# ============================================================
# Kafka Setup
# ============================================================
def create_consumer() -> KafkaConsumer:
    for attempt in range(30):
        try:
            consumer = KafkaConsumer(
                INPUT_TOPIC,
                bootstrap_servers=KAFKA_SERVERS,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                group_id="rag-explainer",
                auto_offset_reset="latest",
            )
            print(f"Consumer connected: {INPUT_TOPIC}")
            return consumer
        except Exception as e:
            print(f"Kafka not ready (attempt {attempt + 1}/30): {e}")
            time.sleep(2)
    raise ConnectionError(f"Could not connect to Kafka")


def create_producer() -> KafkaProducer:
    for attempt in range(30):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8"),
            )
            print(f"Producer connected: {OUTPUT_TOPIC}")
            return producer
        except Exception as e:
            print(f"Kafka not ready (attempt {attempt + 1}/30): {e}")
            time.sleep(2)
    raise ConnectionError(f"Could not connect to Kafka")


# ============================================================
# Main
# ============================================================
def main():
    print("=" * 60)
    print("FRAUD DETECTION — RAG Explainability Service")
    print("=" * 60)
    print(f"Kafka: {KAFKA_SERVERS}")
    print(f"Input: {INPUT_TOPIC} → Output: {OUTPUT_TOPIC}")
    print(f"Ollama: {OLLAMA_URL} ({OLLAMA_MODEL})")
    print(f"ChromaDB: {CHROMA_DIR}")
    print("=" * 60)

    # Initialize vector store
    store = FraudCaseStore(CHROMA_DIR)
    store.seed(SEED_CASES_PATH)

    # Wait for Ollama
    wait_for_ollama(OLLAMA_URL, OLLAMA_MODEL)

    # Connect Kafka
    consumer = create_consumer()
    producer = create_producer()

    explained_count = 0
    print("\nListening for anomalies...\n")

    try:
        for message in consumer:
            anomaly_event = message.value
            txn = anomaly_event.get("transaction", {})
            cc_last4 = str(txn.get("cc_num", ""))[-4:]

            print(f"  Processing anomaly: card ...{cc_last4} | "
                  f"${txn.get('amt', 0):.2f} | "
                  f"score={anomaly_event.get('anomaly_score', 0):.4f}")

            # Step 1: Build description for similarity search
            description = build_transaction_description(anomaly_event)

            # Step 2: Retrieve similar historical cases
            similar_cases = store.query(description, top_k=TOP_K)
            print(f"    Retrieved {len(similar_cases)} similar cases "
                  f"(best match: {similar_cases[0]['metadata']['type'] if similar_cases else 'none'})")

            # Step 3: Generate explanation via LLM
            explanation = generate_explanation(
                OLLAMA_URL, OLLAMA_MODEL, description, similar_cases
            )
            print(f"    Explanation: {explanation[:120]}...")

            # Step 4: Publish enriched event
            explained_event = {
                **anomaly_event,
                "explanation": explanation,
                "similar_cases": [
                    {
                        "id": c["id"],
                        "type": c["metadata"]["type"],
                        "similarity": round(1 - c["distance"], 3),
                    }
                    for c in similar_cases
                ],
                "explained_at": datetime.now().isoformat(),
            }

            producer.send(
                OUTPUT_TOPIC,
                key=str(txn.get("cc_num", "")),
                value=explained_event,
            )

            explained_count += 1
            print(f"    Published to {OUTPUT_TOPIC} (total: {explained_count})\n")

    except KeyboardInterrupt:
        print(f"\nStopped. Explained {explained_count} anomalies.")
    finally:
        consumer.close()
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
