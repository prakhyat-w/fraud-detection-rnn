# Real-Time Transaction Anomaly Detection with RAG Explainability

A streaming anomaly detection pipeline that processes credit card transactions in real-time using Apache Kafka, detects suspicious activity with an LSTM autoencoder, and generates human-readable explanations using RAG (Retrieval-Augmented Generation).

## Architecture

```
┌─────────────────┐     ┌──────────────────┐     ┌───────────────────┐
│   Transaction    │     │   Kafka Topic    │     │  Anomaly Detector │
│    Producer      │────▶│  [transactions]  │────▶│    (Consumer)     │
│                  │     │                  │     │                   │
│ Synthetic data   │     │                  │     │ Feature engine +  │
│ 50 users, 3%     │     │                  │     │ LSTM autoencoder  │
│ fraud rate       │     │                  │     │ + weighted scoring│
└─────────────────┘     └──────────────────┘     └────────┬──────────┘
                                                          │ Flagged
                                                          ▼
                                                 ┌──────────────────┐
                                                 │   Kafka Topic    │
                                                 │   [anomalies]    │
                                                 └────────┬─────────┘
                                                          │
                                                          ▼
                                                 ┌──────────────────┐
                                                 │  RAG Explainer   │
                                                 │  (Coming soon)   │
                                                 │                  │
                                                 │ ChromaDB + LLM   │
                                                 └────────┬─────────┘
                                                          │
                                                          ▼
                                                 ┌──────────────────┐
                                                 │    Streamlit     │
                                                 │    Dashboard     │
                                                 │  (Coming soon)   │
                                                 └──────────────────┘
```

## Quick Start

```bash
# 1. Copy your trained model artifacts into the project
cp path/to/model_artifacts/* model_artifacts/

# 2. Start everything
docker-compose up --build

# 3. Watch the logs
docker-compose logs -f fraud-consumer
```

That's it. Kafka, Zookeeper, the producer, and consumer all spin up together.

## Model Performance

The LSTM autoencoder was trained on **normal transactions only** (zero fraud labels) and achieves:

| Metric | Value |
|---|---|
| ROC AUC | 0.91 |
| Fraud F1 | 0.34 |
| Fraud Precision | 0.37 |
| Fraud Recall | 0.32 |

**Why these numbers are good for an unsupervised model:** This is not a classifier — it's an anomaly triage system. It reduces analyst review volume by ~95% while capturing a significant portion of fraud. The RAG explainability layer then provides context for each flagged transaction.

## Design Decisions

**Why LSTM autoencoder over a classifier?**
The data is 99.5% normal, 0.5% fraud. A standard classifier trained on this imbalance learns to predict "normal" for everything (99.5% accuracy, 0% fraud detection). The autoencoder sidesteps this by learning *only* what normal looks like — fraud is anything it can't reconstruct.

**Why feature-weighted reconstruction error?**
Per-feature analysis revealed `amt` has 11.5x fraud/normal separation while geographic features (speed, distance) have ~0x. Data-driven weights amplify the signal from features that actually discriminate, while zeroing out dead weight features.

**Why Kafka?**
Kafka provides durable, replayable, ordered streams — essential for maintaining per-user transaction windows. The consumer can crash, restart, and resume exactly where it left off.

## Tech Stack

| Component | Technology |
|---|---|
| Streaming | Apache Kafka (Confluent 7.6) |
| ML Model | PyTorch (LSTM Autoencoder) |
| Feature Engineering | NumPy, custom real-time engine |
| Containerization | Docker Compose |
| Language | Python 3.11 |

## Project Structure

```
fraud-detection-rag/
├── docker-compose.yml          # Orchestrates all services
├── producer/
│   ├── Dockerfile
│   └── producer.py             # Synthetic transaction generator
├── consumer/
│   ├── Dockerfile
│   └── consumer.py             # Anomaly detection pipeline
├── model_artifacts/            # Trained model (from notebook)
│   ├── lstm_autoencoder.pth
│   ├── scaler.pkl
│   ├── threshold.json
│   └── inference.py
├── model_training/             # Training notebook
│   └── lstm_anomaly_detector_v4.ipynb
├── rag_explainer/              # (Coming soon)
├── dashboard/                  # (Coming soon)
└── README.md
```

## Configuration

Environment variables (set in docker-compose.yml):

| Variable | Default | Description |
|---|---|---|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` | Kafka broker address |
| `TRANSACTIONS_PER_SECOND` | `5` | Producer throughput |
| `INPUT_TOPIC` | `transactions` | Raw transaction topic |
| `OUTPUT_TOPIC` | `anomalies` | Flagged anomaly topic |
| `MODEL_ARTIFACTS_DIR` | `/app/model_artifacts` | Path to model files |

## Next Steps

- [ ] RAG explainability layer (ChromaDB + Ollama)
- [ ] Streamlit real-time dashboard
- [ ] Model drift detection
- [ ] Prometheus + Grafana monitoring
