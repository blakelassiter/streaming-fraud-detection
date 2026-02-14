#!/bin/bash
set -euo pipefail

# Produce test account, merchant, and transaction data to Kafka
# for end-to-end enrichment pipeline testing.

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"
PROJECT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
PYTHON="${PROJECT_DIR}/.venv/bin/python3"

echo "Producing test data for enrichment pipeline..."

cd "$PROJECT_DIR"

"$PYTHON" << 'PYTHON_EOF'
import time
from confluent_kafka import Producer
from confluent_kafka.serialization import SerializationContext, MessageField
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer

schema_registry_conf = {"url": "http://localhost:8081"}
kafka_conf = {"bootstrap.servers": "localhost:9092"}

schema_registry_client = SchemaRegistryClient(schema_registry_conf)
producer = Producer(kafka_conf)


def make_serializer(schema_file):
    with open(f"schemas/{schema_file}") as f:
        schema_str = f.read()
    return AvroSerializer(schema_registry_client, schema_str, lambda obj, ctx: obj)


def produce(topic, serializer, value, label):
    producer.produce(
        topic=topic,
        value=serializer(value, SerializationContext(topic, MessageField.VALUE)),
        on_delivery=lambda err, msg: print(
            f"  [{label}] -> {msg.topic()} [{msg.partition()}] @ {msg.offset()}"
            if err is None
            else f"  [{label}] FAILED: {err}"
        ),
    )
    producer.flush(10)


account_serializer = make_serializer("account.avsc")
merchant_serializer = make_serializer("merchant.avsc")
tx_serializer = make_serializer("transaction.avsc")

# 1. Account update
print("1. Producing account update (acct-12345)...")
produce("account-updates", account_serializer, {
    "account_id": "acct-12345",
    "customer_id": "cust-001",
    "account_type": "CHECKING",
    "status": "ACTIVE",
    "created_at": int(time.time() * 1000) - 86400000,
    "risk_score": 0.25,
    "country": "US",
    "updated_at": int(time.time() * 1000),
}, "Account")

# 2. Merchant update
print("2. Producing merchant update (merch-99)...")
produce("merchant-updates", merchant_serializer, {
    "merchant_id": "merch-99",
    "merchant_name": "Test Electronics",
    "category": "electronics",
    "country": "US",
    "risk_level": "LOW",
    "is_blacklisted": False,
    "updated_at": int(time.time() * 1000),
}, "Merchant")

# 3. Wait for broadcast state propagation
print("3. Waiting 2 seconds for broadcast state propagation...")
time.sleep(2)

# 4. Valid transaction
print("4. Producing valid transaction...")
produce("transactions", tx_serializer, {
    "transaction_id": "test-enriched-tx-001",
    "account_id": "acct-12345",
    "merchant_id": "merch-99",
    "amount": 142.50,
    "currency": "USD",
    "transaction_type": "PURCHASE",
    "channel": "ONLINE",
    "location": {
        "latitude": 33.5186,
        "longitude": -86.8104,
        "country": "US",
        "city": "Birmingham",
    },
    "timestamp": int(time.time() * 1000),
    "metadata": {"source": "test-script"},
}, "Valid TX")

# 5. Invalid transaction (negative amount -> dead letter)
print("5. Producing invalid transaction (negative amount)...")
produce("transactions", tx_serializer, {
    "transaction_id": "test-invalid-tx-001",
    "account_id": "acct-12345",
    "merchant_id": "merch-99",
    "amount": -50.00,
    "currency": "USD",
    "transaction_type": "REFUND",
    "channel": "ONLINE",
    "timestamp": int(time.time() * 1000),
}, "Invalid TX")

print()
print("All test data produced. Check Flink logs for ENRICHED output and dead-letter topic.")
PYTHON_EOF
