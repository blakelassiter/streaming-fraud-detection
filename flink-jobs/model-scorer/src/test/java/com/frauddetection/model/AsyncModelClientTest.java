package com.frauddetection.model;

import com.frauddetection.Channel;
import com.frauddetection.EnrichedTransaction;
import com.frauddetection.TransactionType;
import com.frauddetection.rules.ScoredTransaction;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class AsyncModelClientTest {

    private ScoredTransaction makeScoredTx() {
        EnrichedTransaction tx = EnrichedTransaction.newBuilder()
                .setTransactionId("tx-001")
                .setAccountId("acct-123")
                .setMerchantId("merch-99")
                .setAmount(142.50)
                .setCurrency("USD")
                .setTransactionType(TransactionType.PURCHASE)
                .setChannel(Channel.ONLINE)
                .setTimestamp(System.currentTimeMillis())
                .build();

        Map<String, Double> ruleScores = new HashMap<>();
        ruleScores.put("velocity", 0.5);
        ruleScores.put("blacklist", 0.0);
        Map<String, String> explanations = new HashMap<>();
        explanations.put("velocity", "6 txns in window");

        return new ScoredTransaction(tx, ruleScores, explanations);
    }

    @Test
    void buildRequestJsonContainsRequiredFields() {
        String json = AsyncModelClient.buildRequestJson(makeScoredTx());
        assertTrue(json.contains("\"transaction_id\":\"tx-001\""));
        assertTrue(json.contains("\"account_id\":\"acct-123\""));
        assertTrue(json.contains("\"amount\":142.5"));
        assertTrue(json.contains("\"transaction_type\":\"PURCHASE\""));
        assertTrue(json.contains("\"channel\":\"ONLINE\""));
    }

    @Test
    void buildRequestJsonContainsRuleScores() {
        String json = AsyncModelClient.buildRequestJson(makeScoredTx());
        assertTrue(json.contains("\"rule_scores\":{"));
        assertTrue(json.contains("\"velocity\":0.5"));
        assertTrue(json.contains("\"blacklist\":0.0"));
    }

    @Test
    void buildRequestJsonOmitsNullOptionalFields() {
        String json = AsyncModelClient.buildRequestJson(makeScoredTx());
        assertFalse(json.contains("account_type"));
        assertFalse(json.contains("account_status"));
        assertFalse(json.contains("merchant_category"));
    }

    @Test
    void parseScoreExtractsValue() {
        String body = "{\"transaction_id\":\"tx-001\",\"fraud_score\":0.87,\"model_version\":\"1.0.0\"}";
        Double score = AsyncModelClient.parseScore(body);
        assertNotNull(score);
        assertEquals(0.87, score, 0.001);
    }

    @Test
    void parseScoreReturnsNullForMissingField() {
        String body = "{\"transaction_id\":\"tx-001\",\"latency_ms\":5.2}";
        assertNull(AsyncModelClient.parseScore(body));
    }

    @Test
    void parseScoreReturnsNullForMalformedValue() {
        String body = "{\"fraud_score\":\"not_a_number\"}";
        assertNull(AsyncModelClient.parseScore(body));
    }

    @Test
    void buildRequestJsonEscapesSpecialCharacters() {
        EnrichedTransaction tx = EnrichedTransaction.newBuilder()
                .setTransactionId("tx-\"special\"")
                .setAccountId("acct-123")
                .setMerchantId("merch-99")
                .setAmount(10.0)
                .setCurrency("USD")
                .setTransactionType(TransactionType.PURCHASE)
                .setChannel(Channel.ONLINE)
                .setTimestamp(System.currentTimeMillis())
                .build();
        ScoredTransaction scored = new ScoredTransaction(tx, new HashMap<>(), new HashMap<>());
        String json = AsyncModelClient.buildRequestJson(scored);
        assertTrue(json.contains("tx-\\\"special\\\""));
    }
}
