package com.frauddetection.pipeline;

import com.frauddetection.Account;
import com.frauddetection.EnrichedTransaction;
import com.frauddetection.Merchant;
import com.frauddetection.Transaction;
import com.frauddetection.common.config.PipelineConfig;
import com.frauddetection.common.serde.AvroSerdeFactory;
import com.frauddetection.enrichment.AccountBroadcastFunction;
import com.frauddetection.enrichment.MerchantBroadcastFunction;
import com.frauddetection.enrichment.TransactionValidator;
import com.frauddetection.features.AccountFeatureFunction;
import com.frauddetection.features.FeatureVector;
import com.frauddetection.rules.RuleEngineFunction;
import com.frauddetection.rules.ScoredTransaction;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Fraud detection pipeline.
 *
 * Validates transactions, enriches with account/merchant data via broadcast state,
 * computes per-account features, and applies fraud detection rules.
 */
public class FraudDetectionPipeline {

    private static final Logger LOG = LoggerFactory.getLogger(FraudDetectionPipeline.class);

    public static void main(String[] args) throws Exception {
        LOG.info("Starting Fraud Detection Pipeline");
        LOG.info("Kafka: {}", PipelineConfig.kafkaBootstrapServers());
        LOG.info("Schema Registry: {}", PipelineConfig.schemaRegistryUrl());

        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // --- Sources ---

        KafkaSource<Transaction> txSource = AvroSerdeFactory.kafkaSource(
                PipelineConfig.TOPIC_TRANSACTIONS,
                PipelineConfig.GROUP_FRAUD_DETECTION,
                Transaction.class);

        KafkaSource<Account> accountSource = AvroSerdeFactory.kafkaSource(
                PipelineConfig.TOPIC_ACCOUNT_UPDATES,
                PipelineConfig.GROUP_FRAUD_DETECTION + "-accounts",
                Account.class);

        KafkaSource<Merchant> merchantSource = AvroSerdeFactory.kafkaSource(
                PipelineConfig.TOPIC_MERCHANT_UPDATES,
                PipelineConfig.GROUP_FRAUD_DETECTION + "-merchants",
                Merchant.class);

        DataStream<Transaction> transactions = env.fromSource(
                txSource, WatermarkStrategy.noWatermarks(), "Kafka Transactions Source");

        DataStream<Account> accounts = env.fromSource(
                accountSource, WatermarkStrategy.noWatermarks(), "Kafka Account Updates Source");

        DataStream<Merchant> merchants = env.fromSource(
                merchantSource, WatermarkStrategy.noWatermarks(), "Kafka Merchant Updates Source");

        // --- Validation ---

        SingleOutputStreamOperator<Transaction> validTransactions = transactions
                .process(new TransactionValidator())
                .name("Transaction Validator");

        DataStream<String> deadLetters = validTransactions
                .getSideOutput(TransactionValidator.DEAD_LETTER_TAG);

        // --- Account Enrichment (broadcast join) ---

        BroadcastStream<Account> accountBroadcast =
                accounts.broadcast(AccountBroadcastFunction.ACCOUNT_STATE);

        SingleOutputStreamOperator<EnrichedTransaction> accountEnriched = validTransactions
                .keyBy(Transaction::getAccountId)
                .connect(accountBroadcast)
                .process(new AccountBroadcastFunction())
                .name("Account Enrichment");

        // --- Merchant Enrichment (broadcast join) ---

        BroadcastStream<Merchant> merchantBroadcast =
                merchants.broadcast(MerchantBroadcastFunction.MERCHANT_STATE);

        SingleOutputStreamOperator<EnrichedTransaction> enrichedTransactions = accountEnriched
                .keyBy(EnrichedTransaction::getMerchantId)
                .connect(merchantBroadcast)
                .process(new MerchantBroadcastFunction())
                .name("Merchant Enrichment");

        // --- Feature Computation ---

        DataStream<FeatureVector> features = enrichedTransactions
                .keyBy(EnrichedTransaction::getAccountId)
                .process(new AccountFeatureFunction())
                .name("Feature Computation");

        // --- Rule Engine ---

        DataStream<ScoredTransaction> scored = features
                .map(new RuleEngineFunction())
                .name("Rule Engine");

        // --- Sinks ---

        KafkaSink<EnrichedTransaction> enrichedSink = AvroSerdeFactory.kafkaSink(
                PipelineConfig.TOPIC_ENRICHED_TRANSACTIONS,
                EnrichedTransaction.class);

        enrichedTransactions
                .sinkTo(enrichedSink)
                .name("Enriched Transactions Sink");

        KafkaSink<String> deadLetterSink = KafkaSink.<String>builder()
                .setBootstrapServers(PipelineConfig.kafkaBootstrapServers())
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic(PipelineConfig.TOPIC_DEAD_LETTER)
                                .setValueSerializationSchema(
                                        new SimpleStringSchema())
                                .build())
                .build();

        deadLetters
                .sinkTo(deadLetterSink)
                .name("Dead Letter Sink");

        // --- Debug logging ---

        scored.map(s -> {
            String msg = String.format(
                    "SCORED: id=%s account=%s amount=%.2f rules=%s",
                    s.transaction.getTransactionId(),
                    s.accountId,
                    s.transaction.getAmount(),
                    s.ruleScores);
            LOG.info(msg);
            return msg;
        }).name("Scored Transaction Logger");

        env.execute("Fraud Detection Pipeline");
    }
}
