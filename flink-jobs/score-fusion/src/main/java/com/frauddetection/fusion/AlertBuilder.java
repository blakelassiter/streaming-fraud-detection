package com.frauddetection.fusion;

import com.frauddetection.AlertType;
import com.frauddetection.Decision;
import com.frauddetection.FraudAlert;
import com.frauddetection.common.config.PipelineConfig;
import com.frauddetection.rules.ScoredTransaction;
import org.apache.flink.api.common.functions.MapFunction;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Builds FraudAlert Avro records from scored transactions.
 * Applies score fusion, decision routing and explanation generation.
 */
public class AlertBuilder implements MapFunction<ScoredTransaction, FraudAlert> {

    private final WeightedScoreFusion fusion;
    private final DecisionRouter router;
    private final ExplanationBuilder explanationBuilder;

    public AlertBuilder() {
        this.fusion = new WeightedScoreFusion();
        this.router = new DecisionRouter(
                PipelineConfig.reviewThreshold(),
                PipelineConfig.declineThreshold());
        this.explanationBuilder = new ExplanationBuilder();
    }

    @Override
    public FraudAlert map(ScoredTransaction scored) {
        double fusedScore = fusion.fuse(scored);
        Decision decision = router.route(fusedScore);
        AlertType alertType = determineAlertType(scored);
        String explanation = explanationBuilder.build(
                scored, fusedScore, decision.toString());

        Map<String, Double> ruleScoresCopy = new HashMap<>(scored.ruleScores);

        return FraudAlert.newBuilder()
                .setAlertId(UUID.randomUUID().toString())
                .setTransactionId(scored.transaction.getTransactionId())
                .setAccountId(scored.transaction.getAccountId())
                .setAlertType(alertType)
                .setRiskScore(fusedScore)
                .setRuleScores(ruleScoresCopy)
                .setModelScore(scored.modelScore)
                .setDecision(decision)
                .setExplanation(explanation)
                .setCreatedAt(System.currentTimeMillis())
                .build();
    }

    static AlertType determineAlertType(ScoredTransaction scored) {
        String highestRule = null;
        double highestScore = 0.0;

        for (Map.Entry<String, Double> entry : scored.ruleScores.entrySet()) {
            if (entry.getValue() > highestScore) {
                highestScore = entry.getValue();
                highestRule = entry.getKey();
            }
        }

        if (scored.modelScore != null && scored.modelScore > highestScore) {
            return AlertType.MODEL_HIGH_RISK;
        }

        if (highestRule == null) return AlertType.VELOCITY;

        return switch (highestRule) {
            case "velocity" -> AlertType.VELOCITY;
            case "geo_anomaly" -> AlertType.GEO_ANOMALY;
            case "amount_threshold" -> AlertType.AMOUNT_ANOMALY;
            case "card_testing" -> AlertType.CARD_TESTING;
            case "blacklist" -> AlertType.BLACKLIST;
            default -> AlertType.VELOCITY;
        };
    }
}
