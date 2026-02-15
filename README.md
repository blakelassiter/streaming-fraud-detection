# Streaming Fraud Detection System

[![CI](https://github.com/blakelassiter/streaming-fraud-detection/actions/workflows/ci.yml/badge.svg)](https://github.com/blakelassiter/streaming-fraud-detection/actions/workflows/ci.yml)

A real-time fraud detection pipeline built with Apache Flink 2.2 and Kafka 4.1. Transactions flow through validation, enrichment with account and merchant data via broadcast state joins, per-account feature computation, a five-rule scoring engine, async ML model scoring and weighted score fusion - producing approve, review or decline decisions in milliseconds.

> Companion repo for the [Real-Time Data Engineering](https://medium.com/@blakelassiter) series.

## Architecture

![Architecture](docs/images/architecture.svg)

Transactions enter through Kafka, pass through validation (invalid records route to a dead-letter topic) and get enriched with account and merchant data via broadcast state joins. The enriched stream feeds into per-account feature computation with rolling statistics and velocity tracking. A rule engine applies five fraud detection rules, an async ML model scorer adds a probability estimate and a score fusion layer combines everything into a final decision routed to the appropriate output topic.

## Quick Start

### Prerequisites

- Docker and Docker Compose v2
- Java 17
- Maven 3.8+
- Python 3.11+ with [uv](https://docs.astral.sh/uv/)
- Make

### Run It

```bash
# Start Kafka, Schema Registry, Flink and model service
make up && make wait-healthy

# Build the Flink job JAR
make build

# Create Kafka topics and register Avro schemas
make setup

# Deploy the pipeline to Flink
make deploy-jobs

# Start Prometheus, Grafana and kafka-exporter
make start-monitoring

# Start the transaction generator (100 TPS, 2% fraud rate)
make start-generator
```

Open [Grafana](http://localhost:3000) (admin/admin) to watch transactions flow through the pipeline.

### Try the Demos

```bash
make demo-lag            # 10x traffic burst, watch consumer lag spike and recover
make demo-model-down     # Kill ML service, watch rule-only fallback
make demo-backpressure   # Throttle TaskManager CPU, observe backpressure propagation
make demo-recovery       # Kill TaskManager, watch checkpoint recovery restore state
```

See [demo/README.md](demo/README.md) for detailed walkthroughs.

## What It Demonstrates

| Concept | Implementation |
|---------|---------------|
| Broadcast state joins | Account and merchant enrichment via `KeyedBroadcastProcessFunction` |
| Keyed state with rolling stats | Per-account feature computation (velocity, avg amount, stddev) |
| Async I/O | ML model scoring with timeout fallback to rules-only |
| Side outputs | Dead-letter routing for invalid transactions |
| Custom Flink metrics | Alert counters by decision type and rule trigger |
| Avro + Schema Registry | All Kafka serialization with schema evolution support |
| Checkpoint recovery | Exactly-once processing with automatic state restoration |
| Score fusion | Weighted combination of rule and model scores with renormalization |

## Fraud Detection Rules

| Rule | Detects | Score Range |
|------|---------|-------------|
| Velocity | High transaction frequency (>5 in 5-min window) | 0.0 - 1.0 |
| Geo Anomaly | Impossible travel (>900 km/h between transactions) | 0.0 / 0.5 / 0.9 |
| Amount Threshold | Statistical outliers via z-score against account history | 0.0 / 0.2 / 0.5 / 0.9 |
| Card Testing | Multiple small probing transactions (<$1 or <$5) | 0.0 / 0.6 / 0.8 |
| Blacklist | Blacklisted merchants, suspended accounts, high-risk flags | 0.0 / 0.4 / 0.7 / 1.0 |

Rule scores are fused with the ML model score using configurable weights. See [ARCHITECTURE.md](docs/ARCHITECTURE.md) for scoring details.

## Project Structure

| Directory | Language | Purpose |
|-----------|----------|---------|
| `flink-jobs/common` | Java | Shared config, Avro serde factory, geo utilities |
| `flink-jobs/enrichment` | Java | Transaction validation, account and merchant broadcast joins |
| `flink-jobs/feature-computation` | Java | Per-account rolling statistics and velocity tracking |
| `flink-jobs/rule-engine` | Java | Five fraud detection rules with scoring interface |
| `flink-jobs/model-scorer` | Java | Async I/O client for ML model service |
| `flink-jobs/score-fusion` | Java | Weighted score fusion, decision routing, alert building |
| `flink-jobs/pipeline` | Java | Main pipeline assembly |
| `model-service` | Python | FastAPI ML model service with sklearn classifier |
| `generator` | Python | Configurable transaction generator with fraud patterns |
| `schemas` | Avro | Schema definitions for all Kafka topics |
| `monitoring` | YAML/JSON | Prometheus config and Grafana dashboards |
| `demo` | Bash | Interactive demo scripts for failure scenarios |
| `scripts` | Bash | Setup scripts for topics, schemas and test data |

## Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `KAFKA_BOOTSTRAP_SERVERS` | `kafka:29092` | Kafka broker address |
| `SCHEMA_REGISTRY_URL` | `http://schema-registry:8081` | Confluent Schema Registry URL |
| `MODEL_TIMEOUT_MS` | `2000` | ML model request timeout (ms) |
| `REVIEW_THRESHOLD` | `0.3` | Fused score threshold for REVIEW decision |
| `DECLINE_THRESHOLD` | `0.7` | Fused score threshold for DECLINE decision |

See [CONFIGURATION.md](docs/CONFIGURATION.md) for the full reference.

## Monitoring

Three Grafana dashboards cover the full stack: pipeline alerts and decisions, Flink job health and Kafka topic throughput. See [MONITORING.md](docs/MONITORING.md) for details.

## Related Articles

1. [Streaming vs Batch: What I Learned the Hard Way](https://medium.com/@blakelassiter/streaming-vs-batch-what-i-learned-the-hard-way-8a8d4921a896)
2. [The Distributed Systems Concepts That Actually Matter for Streaming](https://medium.com/@blakelassiter/distributed-systems-foundations-for-streaming-6fcea36e17cf)
3. [Kafka Internals: What Senior Engineers Actually Need to Know](https://medium.com/@blakelassiter/kafka-deep-dive-beyond-the-basics-6c822964f0ef)
4. [The Exactly-Once Problem in Streaming Pipelines](https://medium.com/@blakelassiter/the-exactly-once-problem-in-streaming-pipelines-175344cd9628)
5. [Flink from the Ground Up: The Mental Model You Need](https://medium.com/@blakelassiter/flink-from-the-ground-up-the-mental-model-you-need-1f2f5bfb614e)
6. [When Flink State Goes Wrong: Checkpoints, Recovery & Fault Tolerance](https://medium.com/@blakelassiter/when-flink-state-goes-wrong-checkpoints-recovery-fault-tolerance-7f0d9ab937d7)
7. [Late Data Will Break Your Pipeline: Time & Windowing in Flink](https://medium.com/@blakelassiter/late-data-will-break-your-pipeline-time-windowing-in-flink-a765b01ea37a)
8. [Your Streaming Data Is Missing Context: Enrichment Patterns That Scale](https://medium.com/@blakelassiter/your-streaming-data-is-missing-context-enrichment-patterns-that-scale-d5d006c7246d)
9. [Bad Data Will Find You: Validation Patterns for Streaming Pipelines](https://medium.com/@blakelassiter/bad-data-will-find-you-validation-patterns-for-streaming-pipelines-24bf292d75f3)
10. The Schema Change That Broke Production: Safe Evolution in Streaming
11. Streaming Your Database: CDC Done Right
12. Designing a Fraud Detection System: From Requirements to Architecture
13. Building the Fraud Detection System: Complete Implementation
14. Keeping It Running: Operations for Streaming Pipelines
15. When Streaming Meets the Warehouse: Bridging Real-Time and Analytics

## License

[Apache 2.0](LICENSE)
