package com.example.telematics.producer;

import com.example.telematics.common.json.JsonMapper;
import com.example.telematics.common.model.TelematicsEvent;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class TelematicsProducerApp {

    private static final Logger log = LoggerFactory.getLogger(TelematicsProducerApp.class);

    public static void main(String[] args) {
        String bootstrapServers = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092");
        String topic = System.getenv().getOrDefault("KAFKA_TOPIC", "raw-telematics");

        KafkaProducer<String, String> producer = KafkaProducerFactory.create(bootstrapServers);

        String tripIdNormal = UUID.randomUUID().toString();
        String tripIdDistracted = UUID.randomUUID().toString();

        ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

        scheduler.scheduleAtFixedRate(
                () -> publish(producer, topic, MockDriverGenerator.nextNormalEvent(tripIdNormal)),
                0, 1, TimeUnit.SECONDS);

        scheduler.scheduleAtFixedRate(
                () -> publish(producer, topic, MockDriverGenerator.nextDistractedEvent(tripIdDistracted)),
                0, 1, TimeUnit.SECONDS);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            scheduler.shutdown();
            producer.close();
        }));

        log.info("Publishing mock telematics events for DRV-001 and DRV-002 to topic '{}'", topic);
    }

    private static void publish(KafkaProducer<String, String> producer, String topic, TelematicsEvent event) {
        try {
            String json = JsonMapper.get().writeValueAsString(event);
            producer.send(new ProducerRecord<>(topic, event.getDriverId(), json));
            log.info("Published {}", event);
        } catch (Exception e) {
            log.error("Failed to publish event for driver {}", event.getDriverId(), e);
        }
    }
}
