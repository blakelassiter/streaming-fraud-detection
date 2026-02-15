# Troubleshooting

Runbook-style entries. Each one: symptom, likely cause, fix.

## Flink Job Fails to Start

**Symptom:** `ClassNotFoundException` or "Could not find or load main class" in Flink logs.

**Cause:** JAR not built or not copied to the container.

```bash
make build
make deploy-jobs
```

## Schema Registry Errors

**Symptom:** `RestClientException: Schema not found` or serialization errors in Flink logs.

**Cause:** Schemas not registered or Schema Registry not running.

```bash
# Check Schema Registry is healthy
curl http://localhost:8081/subjects

# Re-register all schemas
make setup-schemas
```

## Kafka Connection Refused

**Symptom:** `Connection to node -1 could not be established` in Flink or generator logs.

**Cause:** Kafka not ready or wrong bootstrap server. Containers use `kafka:29092`, host scripts use `localhost:9092`.

```bash
# Check Kafka is healthy
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# Restart if needed
make down && make up && make wait-healthy
```

## Model Service Timeout

**Symptom:** All model scores show `N/A` in Flink logs. Pipeline continues with rules-only scoring.

**Cause:** Model service not running or unreachable.

```bash
# Check model service health
curl http://localhost:8000/health

# Restart it
docker restart model-service
```

## Consumer Lag Growing

**Symptom:** Grafana Kafka Overview shows increasing consumer group lag that does not drain.

**Cause:** Pipeline throughput is lower than ingestion rate. Could be backpressure, slow model calls or insufficient resources.

```bash
# Check Flink Web UI for backpressure
# http://localhost:8082 -> Running Job -> Task details

# Reduce generator TPS if needed
docker exec generator sh -c 'export TRANSACTIONS_PER_SECOND=50'
make stop-generator && make start-generator
```

## Out of Memory

**Symptom:** Container killed with OOMKilled status. `docker inspect <container> | grep OOMKilled`.

**Cause:** Docker memory limits too low for workload. Default total footprint is ~7 GB.

```bash
# Check current memory usage
docker stats --no-stream

# Increase Docker Desktop memory allocation to 8+ GB
# On WSL2: edit ~/.wslconfig and set memory=8GB, then restart WSL
```

## Checkpoint Failures

**Symptom:** "Checkpoint expired before completing" or permission errors in Flink logs.

**Cause:** Checkpoint storage full or permission issues. Flink containers run as root to avoid this, but volume mounts can still cause problems.

```bash
# Check checkpoint directory
docker exec flink-jobmanager ls -la /tmp/flink-checkpoints

# Clean up old checkpoints
docker exec flink-jobmanager rm -rf /tmp/flink-checkpoints/*
```

## Port Conflicts

**Symptom:** `Bind for 0.0.0.0:8082 failed: port is already allocated`.

**Cause:** Another service is using the port. Default ports: Flink UI (8082), Prometheus (9090), Grafana (3000), Schema Registry (8081), Model Service (8000).

```bash
# Find what's using the port
lsof -i :8082

# Stop the conflicting service or change the port in docker-compose.minimal.yml
```

## Generator Not Producing

**Symptom:** No messages appearing on the `transactions` topic. Generator logs show errors.

**Cause:** Kafka not ready or schemas not registered. The generator needs both.

```bash
# Verify topics exist
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

# Verify schemas are registered
curl -s http://localhost:8081/subjects | python3 -m json.tool

# Restart generator
make stop-generator && make start-generator
```

## Tests Fail After Schema Changes

**Symptom:** Compilation errors referencing Avro-generated classes like `Transaction` or `FraudAlert`.

**Cause:** Avro codegen has not run since schema changes. The maven-avro-plugin generates classes during the build.

```bash
# Regenerate Avro classes and rebuild
cd flink-jobs && mvn clean package -DskipTests
```

If you see "Can't redefine" errors, the avro-maven-plugin two-pass build order may be wrong. Base schemas (transaction, account, merchant) must compile before enriched-transaction and fraud-alert which reference them.
