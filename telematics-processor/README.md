# telematics-processor

Consumes raw telematics events from Kafka, batches them into per-driver 60s
windows, classifies each window's driving behavior via OpenAI's GPT-4o, and
prints an alert/info line to the console.

For the full system picture (producer + processor + diagrams), see the
top-level [README.md](../README.md) and [ARCHITECTURE.md](../ARCHITECTURE.md).
This file focuses specifically on this module and on the OpenAI call.

## Entry point

[`TelematicsProcessorApp.main()`](src/main/java/com/example/telematics/processor/TelematicsProcessorApp.java)

```
KafkaConsumer.poll(500ms) --> WindowBuffer.addEvent() --> WindowBuffer.flushDueWindows()
                                                                   |
                                                  (every windowSeconds, per driverId)
                                                                   v
                                              OpenAIClassifier.classify() --> AlertService.report()
```

## Classes

| Class | Responsibility |
|---|---|
| `TelematicsProcessorApp` | Entry point. Runs the consumer poll loop, feeds events to `WindowBuffer`, wires the flush callback to `OpenAIClassifier` → `AlertService`. |
| `KafkaConsumerFactory` | Builds a configured `KafkaConsumer<String, String>` (bootstrap servers, group id, deserializers, `auto.offset.reset=earliest`). |
| `WindowBuffer` | Buffers events per `driverId`; when a driver's window exceeds `windowSeconds`, flushes the batch to a callback. |
| `OpenAIClassifier` | Builds the prompt from a window's events, calls the OpenAI Chat Completions API, parses the JSON reply into a `RiskAssessment`. |
| `RiskAssessment` | DTO matching the JSON shape the model is instructed to return. |
| `AlertService` | Thresholds `riskScore` and prints an INFO (`✅`) or ALERT (`⚠`) block. |

## Calling the OpenAI model

All of this lives in
[`OpenAIClassifier.java`](src/main/java/com/example/telematics/processor/OpenAIClassifier.java).
Dependency: `com.openai:openai-java` (the official Java SDK, backed by OkHttp).

### 1. Client construction

```java
String apiKey = System.getenv("OPENAI_API_KEY");
if (apiKey == null || apiKey.isBlank()) {
    throw new IllegalStateException("OPENAI_API_KEY is not set. ...");
}
this.client = OpenAIOkHttpClient.builder().apiKey(apiKey).build();
```
One `OpenAIClient` is created in the `OpenAIClassifier` constructor and
reused for every window/driver — it is not rebuilt per call. The API key is
read once from the `OPENAI_API_KEY` environment variable (set via `.env`,
see the root README); construction fails fast if it's missing, so a
misconfigured run fails at startup rather than on the first window flush.

### 2. Building the request

`classify(driverId, windowStart, windowEnd, events)` is called once per
window flush (one driver, one 60s batch of `TelematicsEvent`). It builds two
prompt pieces:

**System prompt** (fixed, defined as a constant) — sets the model's role and
**forces a strict JSON output contract**:
```java
private static final String SYSTEM_PROMPT = """
        You are an expert auto insurance underwriter and driving behavior analyst.
        Analyze the following 60-second window of telematics events for a single driver.

        Return ONLY a valid JSON object - no explanation, no markdown, no preamble.

        Required JSON structure:
        {
          "classification": "NORMAL | AGGRESSIVE | DISTRACTED | FATIGUED | RECKLESS",
          "riskScore": 0.0 to 1.0,
          "confidence": 0.0 to 1.0,
          "signals": ["signal 1", "signal 2", "signal 3"],
          "summary": "2-3 sentence plain English summary",
          "recommendation": "MONITOR | ALERT_DRIVER | FLAG_FOR_REVIEW"
        }
        """;
```

**User prompt** (built per call, in `buildUserPrompt()`) — embeds the
window's metadata plus the *entire batch of raw events as a JSON array*:
```java
String eventsJson = JsonMapper.get().writeValueAsString(events);
return """
        Driver: %s
        Window: %s to %s
        Road type: %s
        Speed limit: %d mph
        Weather: %s
        Time of day: %s

        Telematics events (%d events in this 60-second window):
        %s

        Classify this driver's behavior and assess risk.
        """.formatted(driverId, windowStart, windowEnd, first.getRoadType(), first.getSpeedLimitMph(),
        first.getWeatherCondition(), first.getTimeOfDay(), events.size(), eventsJson);
```
Note the model never sees individually-engineered features (e.g. "average
braking G") — it receives the raw per-second events and is left to reason
over the whole window itself, which is the core premise of the POC (context-
aware reasoning vs. fixed thresholds).

### 3. Sending the request

```java
ChatCompletionCreateParams params = ChatCompletionCreateParams.builder()
        .model(ChatModel.of("gpt-4o"))
        .addSystemMessage(SYSTEM_PROMPT)
        .addUserMessage(userPrompt)
        .build();

ChatCompletion completion = client.chat().completions().create(params);
```
- `ChatCompletionCreateParams.builder()` assembles the request: model name
  (`gpt-4o`), the two messages (system + user), in that order. No other
  parameters are set — temperature, max tokens, response-format/JSON-mode,
  etc. are left at SDK defaults. This means JSON output is enforced purely
  by prompt instruction ("Return ONLY a valid JSON object"), not by the
  API's structured-output/JSON-mode feature — which is why step 4 below has
  to defensively strip markdown fences.
- `client.chat().completions().create(params)` is a **synchronous, blocking**
  HTTPS POST to OpenAI's Chat Completions endpoint. It blocks the
  processor's single main thread until GPT-4o responds — there's no
  worker pool or async call here, so one slow classification delays the
  next window flush check (acceptable for this 2-driver POC).

### 4. Retrieving and parsing the response

```java
String content = completion.choices().get(0).message().content().orElse("");

RiskAssessment assessment = JsonMapper.get().readValue(stripCodeFences(content), RiskAssessment.class);
assessment.setDriverId(driverId);
assessment.setWindowStart(windowStart.toString());
assessment.setWindowEnd(windowEnd.toString());
return assessment;
```
- `completion.choices().get(0)` — Chat Completions can return multiple
  candidate completions (`n` parameter); since `n` is never set, the API
  defaults to exactly one, so index `0` is always the only choice.
- `.message().content().orElse("")` — pulls the assistant message's text
  content. It's an `Optional<String>` because a response could theoretically
  have no text content (e.g. a tool-call-only response); `.orElse("")`
  falls back to empty string rather than throwing.
- `stripCodeFences(content)` — defensive cleanup: if the model wraps its
  answer in ` ```json ... ``` ` despite being told not to, this strips the
  leading/trailing fence so the remaining string is parseable JSON.
- `JsonMapper.get().readValue(json, RiskAssessment.class)` — Jackson
  deserializes the model's JSON text directly into a `RiskAssessment` POJO.
  The field names in `RiskAssessment` (`classification`, `riskScore`,
  `confidence`, `signals`, `summary`, `recommendation`) must match the keys
  the system prompt instructs the model to return — this is an implicit
  contract enforced only by the prompt text and the POJO shape, not by a
  schema validator. A response with a missing/misnamed field would leave
  that property `null`/`0.0` on the resulting object (no exception, because
  there's no `@JsonProperty(required = true)`), unless the JSON itself is
  malformed, in which case `readValue` throws and the caller logs and skips
  the window (see `TelematicsProcessorApp.onWindowFlush`).
- `driverId`, `windowStart`, `windowEnd` are **not** part of the model's
  response — they're stamped onto the `RiskAssessment` *after* parsing,
  since the model only ever saw the driver id as a string in the prompt
  text, not as something it's expected to echo back reliably.

### 5. Where the response is used

The returned `RiskAssessment` flows straight into
[`AlertService.report()`](src/main/java/com/example/telematics/processor/AlertService.java),
called from
[`TelematicsProcessorApp.onWindowFlush()`](src/main/java/com/example/telematics/processor/TelematicsProcessorApp.java):
```java
RiskAssessment assessment = classifier.classify(driverId, start, end, events);
alertService.report(assessment);
```
`AlertService` compares `assessment.getRiskScore()` against
`RISK_ALERT_THRESHOLD` (env var, default `0.7`):
- `riskScore <= threshold` → one-line `✅` summary to stdout (driver, classification, risk, confidence, signals).
- `riskScore > threshold` → multi-line `⚠ ALERT` block to stdout (adds the full summary and the model's recommended action).

This is the only consumer of the AI response in the current codebase — there
is no persistence layer yet (see "Next steps" in the root README for
planned database/dashboard storage).

## Configuration

| Variable | Default | Purpose |
|---|---|---|
| `OPENAI_API_KEY` | — | Required. Used to construct the `OpenAIClient`; the app fails at startup if unset. |
| `KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Kafka broker address. |
| `KAFKA_TOPIC` | `raw-telematics` | Topic to consume. |
| `WINDOW_SECONDS` | `60` | Tumbling window size per driver passed to `WindowBuffer`. |
| `RISK_ALERT_THRESHOLD` | `0.7` | Risk score above which `AlertService` prints an ALERT instead of INFO. |

## Run

```
mvn -pl telematics-processor -am clean package
java -jar telematics-processor/target/telematics-processor.jar
```
Requires Kafka running (`docker compose up -d` from the repo root) and
`OPENAI_API_KEY` set in the environment (or via `.env`, see root README).