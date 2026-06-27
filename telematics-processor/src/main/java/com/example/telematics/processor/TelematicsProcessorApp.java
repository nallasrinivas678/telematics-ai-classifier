package com.example.telematics.processor;

import com.example.telematics.common.json.JsonMapper;
import com.example.telematics.common.model.TelematicsEvent;
import com.example.telematics.processor.model.RiskAssessment;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

public class TelematicsProcessorApp {

    private static final Logger log = LoggerFactory.getLogger(TelematicsProcessorApp.class);

    public static void main(String[] args) {
        String bootstrapServers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String topic = System.getenv().getOrDefault("KAFKA_TOPIC", "raw-telematics");
        long windowSeconds = Long.parseLong(System.getenv().getOrDefault("WINDOW_SECONDS", "60"));
        double riskAlertThreshold = Double.parseDouble(
                System.getenv().getOrDefault("RISK_ALERT_THRESHOLD", "0.7"));

        OpenAIClassifier classifier = new OpenAIClassifier();
        AlertService alertService = new AlertService(riskAlertThreshold);

        WindowBuffer windowBuffer = new WindowBuffer(windowSeconds,
                (driverId, start, end, events) -> onWindowFlush(classifier, alertService, driverId, start, end, events));

        try (KafkaConsumer<String, String> consumer =
                     KafkaConsumerFactory.create(bootstrapServers, "telematics-processor-group")) {
            consumer.subscribe(List.of(topic));
            log.info("Subscribed to topic '{}', windowing every {}s per driver", topic, windowSeconds);

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                for (var record : records) {
                    try {
                        TelematicsEvent event = JsonMapper.get().readValue(record.value(), TelematicsEvent.class);
                        windowBuffer.addEvent(event);
                    } catch (Exception e) {
                        log.error("Failed to parse event: {}", record.value(), e);
                    }
                }
                windowBuffer.flushDueWindows();
            }
        }
    }

    private static void onWindowFlush(OpenAIClassifier classifier, AlertService alertService,
                                       String driverId, Instant start, Instant end, List<TelematicsEvent> events) {
        log.info("Window flush for driver {} [{} -> {}]: {} events", driverId, start, end, events.size());
        try {
            RiskAssessment assessment = classifier.classify(driverId, start, end, events);
            alertService.report(assessment);
        } catch (Exception e) {
            log.error("Failed to classify window for driver {}", driverId, e);
        }
    }
}
