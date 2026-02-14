package com.frauddetection.pipeline;

import com.frauddetection.Transaction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.formats.avro.registry.confluent.ConfluentRegistryAvroDeserializationSchema;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Skeleton fraud detection pipeline.
 *
 * Phase 1: Reads transactions from Kafka, logs to stdout.
 * Later phases add enrichment, feature computation, rules, ML scoring and alerting.
 */
public class FraudDetectionPipeline {

    private static final Logger LOG = LoggerFactory.getLogger(FraudDetectionPipeline.class);

    public static void main(String[] args) throws Exception {
        // Inside Docker: kafka:29092 and http://schema-registry:8081
        // From host: localhost:9092 and http://localhost:8081
        String bootstrapServers = System.getenv()
                .getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092");
        String schemaRegistryUrl = System.getenv()
                .getOrDefault("SCHEMA_REGISTRY_URL", "http://schema-registry:8081");

        LOG.info("Starting Fraud Detection Pipeline");
        LOG.info("Kafka: {}", bootstrapServers);
        LOG.info("Schema Registry: {}", schemaRegistryUrl);

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        KafkaSource<Transaction> kafkaSource = KafkaSource.<Transaction>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics("transactions")
                .setGroupId("flink-fraud-detection")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(
                        ConfluentRegistryAvroDeserializationSchema.forSpecific(
                                Transaction.class,
                                schemaRegistryUrl))
                .build();

        DataStream<Transaction> transactions = env.fromSource(
                kafkaSource,
                WatermarkStrategy.noWatermarks(),
                "Kafka Transactions Source");

        // Phase 1: log each transaction
        transactions.map(tx -> {
            String msg = String.format(
                    "TX: id=%s account=%s amount=%.2f type=%s channel=%s",
                    tx.getTransactionId(),
                    tx.getAccountId(),
                    tx.getAmount(),
                    tx.getTransactionType(),
                    tx.getChannel());
            LOG.info(msg);
            return msg;
        }).name("Transaction Logger");

        env.execute("Fraud Detection Pipeline");
    }
}
