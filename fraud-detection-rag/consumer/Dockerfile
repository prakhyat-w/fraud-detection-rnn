FROM python:3.11-slim

WORKDIR /app

# Install PyTorch CPU-only (smaller image) + dependencies
RUN pip install --no-cache-dir \
    torch --index-url https://download.pytorch.org/whl/cpu \
    && pip install --no-cache-dir \
    kafka-python-ng \
    scikit-learn \
    numpy

COPY consumer.py .

CMD ["python", "-u", "consumer.py"]
