package com.example.telematics.processor;

import com.example.telematics.processor.model.RiskAssessment;

import java.time.LocalTime;
import java.time.format.DateTimeFormatter;

public class AlertService {

    private static final DateTimeFormatter TIME_FORMAT = DateTimeFormatter.ofPattern("HH:mm:ss");

    private final double riskAlertThreshold;

    public AlertService(double riskAlertThreshold) {
        this.riskAlertThreshold = riskAlertThreshold;
    }

    public void report(RiskAssessment assessment) {
        String now = LocalTime.now().format(TIME_FORMAT);
        if (assessment.getRiskScore() > riskAlertThreshold) {
            printAlert(now, assessment);
        } else {
            printInfo(now, assessment);
        }
    }

    private void printInfo(String time, RiskAssessment a) {
        System.out.printf("[%s] %s Driver: %s | %s | Risk: %.2f | Confidence: %.2f%n",
                time, "✅", a.getDriverId(), a.getClassification(), a.getRiskScore(), a.getConfidence());
        System.out.printf("           Signals: %s%n", String.join(", ", a.getSignals()));
    }

    private void printAlert(String time, RiskAssessment a) {
        System.out.printf("[%s] %s  ALERT --- Driver: %s%n", time, "⚠", a.getDriverId());
        System.out.printf("           Classification : %s%n", a.getClassification());
        System.out.printf("           Risk Score     : %.2f%n", a.getRiskScore());
        System.out.printf("           Confidence     : %.2f%n", a.getConfidence());
        System.out.println("           Signals:");
        for (String signal : a.getSignals()) {
            System.out.printf("             - %s%n", signal);
        }
        System.out.printf("           Summary: %s%n", a.getSummary());
        System.out.printf("           Action : %s%n", a.getRecommendation());
    }
}
