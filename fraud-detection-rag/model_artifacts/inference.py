import json
import pickle
from pathlib import Path
from collections import deque
from typing import Optional

import numpy as np
import torch
import torch.nn as nn

import warnings
warnings.filterwarnings("ignore", message="X does not have valid feature names")


class LSTMAutoencoder(nn.Module):
    """LSTM Autoencoder � must match training architecture exactly."""

    def __init__(self, n_features, hidden_dim=64, latent_dim=16,
                 n_layers=2, dropout=0.2):
        super().__init__()
        self.encoder_lstm = nn.LSTM(
            n_features, hidden_dim, n_layers, batch_first=True,
            dropout=dropout if n_layers > 1 else 0)
        self.encoder_fc = nn.Linear(hidden_dim, latent_dim)
        self.decoder_fc = nn.Linear(latent_dim, hidden_dim)
        self.decoder_lstm = nn.LSTM(
            hidden_dim, hidden_dim, n_layers, batch_first=True,
            dropout=dropout if n_layers > 1 else 0)
        self.output_fc = nn.Linear(hidden_dim, n_features)

    def forward(self, x):
        seq_len = x.size(1)
        _, (h_n, _) = self.encoder_lstm(x)
        latent = self.encoder_fc(h_n[-1])
        h = self.decoder_fc(latent).unsqueeze(1).repeat(1, seq_len, 1)
        decoder_out, _ = self.decoder_lstm(h)
        return self.output_fc(decoder_out)


class AnomalyDetector:
    """
    Production anomaly detector for the Kafka streaming pipeline.

    Maintains per-user sliding windows and uses feature-weighted
    reconstruction error for scoring.

    Usage:
        detector = AnomalyDetector("model_artifacts/")
        for transaction in kafka_consumer:
            result = detector.score(user_id, raw_features)
            if result and result["is_anomaly"]:
                publish_to_anomalies_topic(result)
    """

    def __init__(self, artifacts_dir: str):
        artifacts = Path(artifacts_dir)
        self.device = torch.device("cuda" if torch.cuda.is_available() else "cpu")

        # Load config
        with open(artifacts / "threshold.json") as f:
            self.config = json.load(f)
        self.threshold = self.config["optimal_threshold"]
        self.window_size = self.config["window_size"]

        # Load feature weights
        self.feature_weights = torch.tensor(
            self.config["feature_weights"], dtype=torch.float32
        ).to(self.device)

        # Load scaler
        with open(artifacts / "scaler.pkl", "rb") as f:
            self.scaler = pickle.load(f)

        # Load model
        self.model = LSTMAutoencoder(
            n_features=self.config["n_features"],
            hidden_dim=self.config["hidden_dim"],
            latent_dim=self.config["latent_dim"],
            n_layers=self.config["n_layers"],
            dropout=self.config["dropout"],
        ).to(self.device)
        self.model.load_state_dict(
            torch.load(artifacts / "lstm_autoencoder.pth", map_location=self.device)
        )
        self.model.eval()

        # Per-user sliding windows
        self.user_windows: dict[str, deque] = {}

    def score(self, user_id: str, features: np.ndarray) -> Optional[dict]:
        """
        Score a single transaction in the context of user history.

        Args:
            user_id: Unique user/card identifier
            features: Engineered feature array (unscaled), shape (n_features,)

        Returns:
            None if window not full yet, otherwise dict with:
            - is_anomaly (bool)
            - reconstruction_error (float)
            - threshold (float)
        """
        # Scale
        scaled = self.scaler.transform(
            features.reshape(1, -1)
        ).flatten().astype(np.float32)

        # streaming data distribution differs from training data
        scaled = np.clip(scaled, -5.0, 5.0)

        # Maintain sliding window
        if user_id not in self.user_windows:
            self.user_windows[user_id] = deque(maxlen=self.window_size)
        self.user_windows[user_id].append(scaled)

        if len(self.user_windows[user_id]) < self.window_size:
            return None

        # Build sequence and score with weighted error
        sequence = np.array(list(self.user_windows[user_id]), dtype=np.float32)
        tensor = torch.from_numpy(sequence).unsqueeze(0).to(self.device)

        with torch.no_grad():
            reconstruction = self.model(tensor)
            sq_err = (tensor - reconstruction) ** 2
            weighted = sq_err * self.feature_weights.unsqueeze(0).unsqueeze(0)
            error = weighted.mean().item()

        return {
            "is_anomaly": error >= self.threshold,
            "reconstruction_error": round(error, 6),
            "threshold": self.threshold,
        }