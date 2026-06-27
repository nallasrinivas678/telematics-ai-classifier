# Telematics AI Event Classifier

A POC exploring LLM-based driving behavior classification as a richer alternative
to rule-based telematics scoring.

## Problem

Rule-based telematics scoring can't combine signals contextually:

- Hard braking at 25mph in a parking lot vs. 70mph on the highway gets scored the same.
- A driver who slightly exceeds each individual threshold never gets flagged, even
  when the combination of signals indicates real risk.
- Static thresholds don't adapt to road type, weather, or time of day.

This POC explores GPT-4o as a richer, context-aware alternative: instead of fixed
thresholds, the model looks at a window of raw telemetry and reasons about it the
way an underwriter would.

## Architecture

See [ARCHITECTURE.md](ARCHITECTURE.md) for a sequence/flow diagram and a
method-by-method walkthrough of the Kafka and Java code (written for
readers coming from C#/.NET).

```
MockDriverGenerator (DRV-001 normal, DRV-002 distracted)
        |  1 event/sec/driver
        v
KafkaProducer -> topic: raw-telematics (keyed by driverId)
        |
        v
KafkaConsumer -> WindowBuffer (60s tumbling window, independent per driverId)
        |  on flush, batched events for one driver
        v
OpenAIClassifier (GPT-4o, structured JSON output)
        |
        v
RiskAssessment -> AlertService
        |
        +-- riskScore <= threshold -> console INFO
        +-- riskScore >  threshold -> console ALERT
```

## Tech stack

- Java 17, Maven multi-module
- Apache Kafka (single broker, KRaft mode, via Docker Compose)
- OpenAI GPT-4o (official `openai-java` SDK)

## Project structure

- `common` — shared `TelematicsEvent` model.
- `telematics-producer` — generates mock telemetry for two driver profiles and
  publishes to Kafka.
- `telematics-processor` — consumes events, batches them into per-driver 60s
  windows, classifies each window via GPT-4o, and alerts on high risk.

## Run

1. `docker compose up -d` — starts a single-broker Kafka cluster (KRaft mode).
   Optional: open [http://localhost:8080](http://localhost:8080) for Kafka UI.
2. `mvn clean package`
3. Copy `.env.example` to `.env`, fill in `OPENAI_API_KEY` (required for the
   processor's classification step — the producer and windowing work without it).
4. Run the producer:
   `java -jar telematics-producer/target/telematics-producer.jar`
5. Run the processor:
   `java -jar telematics-processor/target/telematics-processor.jar`

## Configuration (env vars)

| Variable | Default | Purpose |
|---|---|---|
| `OPENAI_API_KEY` | — | Required by the processor's classification step |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address |
| `KAFKA_TOPIC` | `raw-telematics` | Topic both apps use |
| `RISK_ALERT_THRESHOLD` | `0.7` | Risk score above which an alert is printed |
| `WINDOW_SECONDS` | `60` | Tumbling window size per driver |

## Sample output

Normal driver (riskScore <= threshold):

```
[14:23:00] ✅ Driver: DRV-001 | NORMAL | Risk: 0.14 | Confidence: 0.92
           Signals: Consistent speed within limit, smooth braking, no phone usage
```

Distracted driver (riskScore > threshold):

```
[14:24:00] ⚠  ALERT --- Driver: DRV-002
           Classification : DISTRACTED
           Risk Score     : 0.82
           Confidence     : 0.88
           Signals:
             - 3 phone screen pickups at 74 mph
             - Speed 9 mph over highway limit
             - High steering angle variance (avg 32 degrees)
             - Late braking pattern (reactive, not anticipatory)
           Summary: Driver showing clear distraction signals. Phone usage
                    at highway speed combined with steering drift suggests
                    divided attention. Trending toward high risk.
           Action : FLAG_FOR_REVIEW
```

## Mock driver profiles

| | DRV-001 (Normal) | DRV-002 (Distracted) |
|---|---|---|
| Speed | 58-65 mph | 70-78 mph |
| Braking | 0.1-0.2G | 0.3-0.6G |
| Acceleration | 0.1-0.2G | 0.2-0.4G |
| Steering | 5-15° | 20-40° |
| Phone pickups | 0 | 2-3 |
| Expected classification | NORMAL, risk 0.1-0.2 | DISTRACTED, risk 0.70-0.85 |

## Next steps

- Persist classifications to a database/dashboard instead of console-only.
- Add a Kafka Streams version of the windowing logic for comparison.
- Expand to more driver profiles (aggressive, fatigued).
