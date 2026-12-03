FROM python:3.12-slim

# Print logs immediately instead of buffering them, so `docker compose logs` is live
ENV PYTHONUNBUFFERED=1
# Same idea as PYTHONPATH=src on the laptop
ENV PYTHONPATH=/app/src

WORKDIR /app

# Install dependencies first: this layer stays cached until requirements.txt changes
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY src/ src/