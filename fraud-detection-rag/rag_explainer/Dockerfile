FROM python:3.11-slim

WORKDIR /app

# Install build dependencies for chromadb (needs C compiler for hnswlib)
RUN apt-get update && \
    apt-get install -y --no-install-recommends build-essential && \
    rm -rf /var/lib/apt/lists/*

RUN pip install --no-cache-dir \
    kafka-python-ng \
    chromadb \
    requests

COPY rag_explainer.py .
COPY seed_cases.json .

CMD ["python", "-u", "rag_explainer.py"]
