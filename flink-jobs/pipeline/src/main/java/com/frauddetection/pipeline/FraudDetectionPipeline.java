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
 * Phase 2: Validates transactions, enriches with account/merchant data via
 * broadcast state, writes enriched output and dead letters to Kafka.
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

        enrichedTransactions.map(e -> {
            String msg = String.format(
                    "ENRICHED: id=%s account=%s merchant=%s amount=%.2f "
                            + "acctStatus=%s merchantCategory=%s blacklisted=%s",
                    e.getTransactionId(),
                    e.getAccountId(),
                    e.getMerchantId(),
                    e.getAmount(),
                    e.getAccountStatus(),
                    e.getMerchantCategory(),
                    e.getIsBlacklisted());
            LOG.info(msg);
            return msg;
        }).name("Enriched Transaction Logger");

        env.execute("Fraud Detection Pipeline");
    }
}
