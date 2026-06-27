# Architecture

This document expands on the [README](README.md) with diagrams and a
method-by-method walkthrough of the Kafka/Java code, aimed at someone coming
from C#/.NET who hasn't used `kafka-clients` before.

## Component diagram

```mermaid
flowchart LR
    subgraph Producer process
        MDG[MockDriverGenerator] --> TPA[TelematicsProducerApp]
        TPA --> KPF[KafkaProducerFactory]
    end

    TPA -->|"JSON, key=driverId"| TOPIC[("Kafka topic\nraw-telematics")]

    subgraph Processor process
        TOPIC --> TProcA[TelematicsProcessorApp]
        KCF[KafkaConsumerFactory] --> TProcA
        TProcA -->|addEvent| WB[WindowBuffer]
        WB -->|"flush: 60s batch per driverId"| TProcA
        TProcA --> OAC[OpenAIClassifier]
        OAC -->|RiskAssessment| AS[AlertService]
    end

    OAC -->|HTTPS prompt| GPT[("OpenAI GPT-4o")]
    GPT -->|JSON completion| OAC
    AS --> Console[("stdout: INFO / ALERT")]
```

`common` (TelematicsEvent, JsonMapper) is the shared library both processes
depend on — it's not a runtime component, just compiled into both JARs.

## Sequence diagram — one driver's 60-second window

```mermaid
sequenceDiagram
    participant Sched as ScheduledExecutorService
    participant Gen as MockDriverGenerator
    participant Prod as KafkaProducer
    participant Topic as Kafka (raw-telematics)
    participant Cons as KafkaConsumer
    participant Buf as WindowBuffer
    participant AI as OpenAIClassifier
    participant GPT as OpenAI API
    participant Alert as AlertService

    loop every 1s
        Sched->>Gen: nextNormalEvent(tripId) / nextDistractedEvent(tripId)
        Gen-->>Sched: TelematicsEvent
        Sched->>Prod: send(topic, key=driverId, json)
        Prod->>Topic: append record
    end

    loop every 500ms (poll loop)
        Cons->>Topic: poll(Duration.ofMillis(500))
        Topic-->>Cons: ConsumerRecords (0..n)
        Cons->>Buf: addEvent(event)  -- per record
        Cons->>Buf: flushDueWindows()
    end

    Note over Buf: window for driverId has been open > 60s
    Buf->>AI: onWindowFlush(driverId, start, end, events)
    AI->>GPT: chat.completions.create(systemPrompt, userPrompt+events JSON)
    GPT-->>AI: JSON {classification, riskScore, ...}
    AI-->>AI: stripCodeFences + parse into RiskAssessment
    AI->>Alert: report(assessment)
    alt riskScore > threshold
        Alert->>Alert: printAlert (⚠ block)
    else
        Alert->>Alert: printInfo (✅ line)
    end
```

## Component responsibilities

| Component | Role |
|---|---|
| `MockDriverGenerator` | Pure function-style factory. Returns a new randomized `TelematicsEvent` per call; no state, no I/O. |
| `TelematicsProducerApp` | Process entry point. Owns the scheduler and the `KafkaProducer`; ticks once per second per driver. |
| `KafkaProducerFactory` | Builds and configures a `KafkaProducer` (bootstrap servers, serializers, acks). |
| `TelematicsEvent` (common) | Wire-format DTO. Same class is serialized by the producer and deserialized by the processor. |
| `JsonMapper` (common) | Shared singleton `ObjectMapper`, so both modules serialize/deserialize identically. |
| `TelematicsProcessorApp` | Process entry point. Owns the poll loop, wires `WindowBuffer` → `OpenAIClassifier` → `AlertService`. |
| `KafkaConsumerFactory` | Builds and configures a `KafkaConsumer` (bootstrap servers, group id, deserializers, offset reset policy). |
| `WindowBuffer` | Per-`driverId` tumbling buffer. Accumulates events; when a driver's window age exceeds `windowSeconds`, swaps the buffer out and fires a callback with the batch. |
| `OpenAIClassifier` | Builds the prompt from a batch of events, calls GPT-4o, parses the structured JSON reply into a `RiskAssessment`. |
| `RiskAssessment` (processor model) | DTO matching the LLM's required JSON shape, with window/driver metadata stamped on afterward. |
| `AlertService` | Terminal sink. Thresholds `riskScore` and prints either a one-line INFO or a detailed ALERT block. |

## Producer event generation & lifecycle

How [TelematicsProducerApp](telematics-producer/src/main/java/com/example/telematics/producer/TelematicsProducerApp.java)
goes from "process starts" to "one normal + one distracted event per second"
to "process stops," walking `main()` top to bottom.

**1. Setup.** Reads `KAFKA_BOOTSTRAP_SERVERS`/`KAFKA_TOPIC` env vars (defaulting
to `localhost:9092` / `raw-telematics`), then builds a single `KafkaProducer`
via `KafkaProducerFactory.create()`. That one producer instance is reused for
every message sent for the life of the process — it is not recreated per event.

**2. Trip IDs.** Generates two random UUIDs once, at startup — one per driver.
They stay fixed for the entire run, so every event for DRV-001 shares
`tripIdNormal` and every event for DRV-002 shares `tripIdDistracted`. This
models "one continuous trip per driver," not a new trip per event.

**3. The two recurring jobs — this is the actual "every second" mechanism:**
```java
ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);

scheduler.scheduleAtFixedRate(
        () -> publish(producer, topic, MockDriverGenerator.nextNormalEvent(tripIdNormal)),
        0, 1, TimeUnit.SECONDS);

scheduler.scheduleAtFixedRate(
        () -> publish(producer, topic, MockDriverGenerator.nextDistractedEvent(tripIdDistracted)),
        0, 1, TimeUnit.SECONDS);
```
- The thread pool has 2 threads, so the two jobs run concurrently and
  independently — one is never waiting on the other.
- `scheduleAtFixedRate(task, initialDelay=0, period=1, SECONDS)` runs `task`
  immediately, then again every 1 second, forever. There's no loop, no
  counter, no end condition in this code — the "continuous" part is entirely
  the scheduler ticking on its own background threads.
- Each tick calls `MockDriverGenerator.nextNormalEvent(...)` (or
  `nextDistractedEvent(...)`) to build a **fresh randomized `TelematicsEvent`**
  for that tick, then hands it to `publish()`.

**4. `publish()`.** For each event: serialize to JSON via the shared
`JsonMapper`, wrap it in a `ProducerRecord` keyed by `driverId`, and call
`producer.send(...)` — async, fire-and-forget, doesn't block waiting for a
broker ack. Any exception (serialization or send failure) is caught and
logged, not thrown, so one bad event never kills the scheduler thread.

**5. Shutdown — there is no self-termination.** After registering the
shutdown hook below, `main()` returns immediately, but the JVM keeps running
because the scheduler's pool threads are regular (non-daemon) threads — the
process stays alive indefinitely, publishing forever. The shutdown hook only
runs when something *external* kills the process (Ctrl+C, `kill`,
`docker stop` → SIGINT/SIGTERM):
```java
Runtime.getRuntime().addShutdownHook(new Thread(() -> {
    scheduler.shutdown();
    producer.close();
}));
```
- `scheduler.shutdown()` stops accepting new ticks and lets any in-flight
  task finish (it does *not* forcibly interrupt them — that would be
  `shutdownNow()`).
- `producer.close()` flushes any buffered/in-flight sends and closes the
  network connection cleanly, so the last in-transit messages aren't lost.

In short: "one normal + one distracted event every second, continuously" is
two independent `scheduleAtFixedRate` jobs with no termination condition; the
"shutdown" is a graceful-cleanup handler for whenever an operator kills the
process, not a programmatic end to the run.

## Java/Kafka walkthrough for a C# developer

A few .NET ↔ Java framing notes before the per-method detail:

- `kafka-clients` (Apache's official Java client) is the rough equivalent of
  `Confluent.Kafka` in .NET — same underlying broker protocol, different API
  shape. Java's client is **blocking/poll-based**, not `async`/`Task`-based.
- There's no `IDisposable`/`using` keyword in Java; the equivalent pattern is
  **try-with-resources**: `try (KafkaConsumer<...> consumer = ...) { ... }`
  calls `consumer.close()` automatically on exit, same guarantee as `using`.
- Java has no nullable-coalescing `??`; `Map.getOrDefault(key, default)` and
  `Optional.orElse(default)` fill that role.
- Java's `"""..."""` is a text block — equivalent to a C# raw string literal
  `"""..."""` (C# 11+) or verbatim `@"..."`.
- Static factory classes with a private constructor (`KafkaProducerFactory`,
  `KafkaConsumerFactory`, `JsonMapper`) are how Java expresses "static-only
  utility class" — C# would just use a `static class`.

### Producer side

**[KafkaProducerFactory.create()](telematics-producer/src/main/java/com/example/telematics/producer/KafkaProducerFactory.java)**
```java
Properties props = new Properties();
props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
props.put(ProducerConfig.ACKS_CONFIG, "all");
return new KafkaProducer<>(props);
```
- `Properties` is Kafka's config bag — like building a `ProducerConfig`
  dictionary in Confluent.Kafka (`new ProducerConfig { BootstrapServers = ... }`),
  except it's an untyped `String→Object` map and config keys are plain string
  constants (`ProducerConfig.BOOTSTRAP_SERVERS_CONFIG` is just `"bootstrap.servers"`).
- The generic `KafkaProducer<String, String>` is parameterized by **key type,
  value type**. You must tell it how to turn each into bytes — that's what the
  serializer config does (`StringSerializer` here, since we hand-serialize to
  JSON ourselves before sending).
- `ACKS_CONFIG = "all"` means "don't consider the write durable until all
  in-sync replicas have it" — the strongest durability setting, analogous to
  setting `Acks = Acks.All` in Confluent.Kafka.
- This factory method has no async equivalent needed — building the client
  object is synchronous and cheap; the network connection is established lazily.

**[TelematicsProducerApp.main()](telematics-producer/src/main/java/com/example/telematics/producer/TelematicsProducerApp.java)**
```java
ScheduledExecutorService scheduler = Executors.newScheduledThreadPool(2);
scheduler.scheduleAtFixedRate(() -> publish(...), 0, 1, TimeUnit.SECONDS);
```
- `ScheduledExecutorService` is the closest Java analog to .NET's `Timer` or
  a recurring `Task.Delay` loop. `scheduleAtFixedRate(task, initialDelay, period, unit)`
  runs `task` immediately (delay 0), then every 1 second, on a thread pool of
  size 2 — one thread per driver's recurring job, running independently.
- The lambda `() -> publish(producer, topic, MockDriverGenerator.nextNormalEvent(tripIdNormal))`
  is a `Runnable` — same shape as a C# `Action` passed to a timer callback.
- `Runtime.getRuntime().addShutdownHook(new Thread(...))` registers a hook
  that runs on JVM shutdown (Ctrl+C / SIGTERM) — the rough equivalent of
  `AppDomain.ProcessExit` or `IHostApplicationLifetime.ApplicationStopping`.
  Here it stops the scheduler and closes the producer cleanly.

**[TelematicsProducerApp.publish()](telematics-producer/src/main/java/com/example/telematics/producer/TelematicsProducerApp.java)**
```java
String json = JsonMapper.get().writeValueAsString(event);
producer.send(new ProducerRecord<>(topic, event.getDriverId(), json));
```
- `JsonMapper.get().writeValueAsString(event)` — Jackson's serialize call,
  equivalent to `JsonSerializer.Serialize(event)` in `System.Text.Json`.
- `ProducerRecord<K, V>` is just an envelope: topic name + key + value (think
  of it like Confluent.Kafka's `Message<TKey, TValue>` combined with the
  topic string you'd pass to `ProduceAsync`).
- `producer.send(record)` is **asynchronous and non-blocking** — it returns a
  `Future<RecordMetadata>` immediately and the actual network write happens
  on an internal background thread. This code doesn't even capture that
  `Future`, so it's fire-and-forget (no per-message ack confirmation, though
  `acks=all` still applies at the broker level once the write happens). If
  you wanted the C#-style `await ProduceAsync(...)` blocking-until-acked
  behavior, you'd call `.get()` on the returned `Future`, which this code
  deliberately doesn't do (keeps the 1-second scheduler ticking smoothly).
- The key (`event.getDriverId()`) determines the partition the record lands
  in — Kafka hashes the key, so all of DRV-001's events always land in the
  same partition, in production order. That's why the per-driver windowing
  downstream can assume ordered, grouped delivery.

### Processor side

**[KafkaConsumerFactory.create()](telematics-processor/src/main/java/com/example/telematics/processor/KafkaConsumerFactory.java)**
- Same `Properties` pattern as the producer factory. `GROUP_ID_CONFIG` is the
  consumer group name — Kafka uses it to track committed offsets and to
  split partitions across multiple consumer instances in the same group
  (not exercised here since there's only one processor instance).
- `AUTO_OFFSET_RESET_CONFIG = "earliest"` means: if this group has no
  committed offset yet (first run, or topic predates the group), start
  reading from the beginning of the topic rather than only new messages.
  Equivalent to `AutoOffsetReset.Earliest` in Confluent.Kafka.

**[TelematicsProcessorApp.main()](telematics-processor/src/main/java/com/example/telematics/processor/TelematicsProcessorApp.java)**
```java
try (KafkaConsumer<String, String> consumer = KafkaConsumerFactory.create(...)) {
    consumer.subscribe(List.of(topic));
    while (true) {
        ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
        for (var record : records) { ... }
        windowBuffer.flushDueWindows();
    }
}
```
- `try (... = ...) { }` is try-with-resources: `consumer.close()` is
  guaranteed on exit (including exceptions), just like `using (var consumer = ...)`.
- `consumer.subscribe(List.of(topic))` — registers interest in one or more
  topics; partition assignment happens automatically on the first `poll()`.
- `consumer.poll(Duration.ofMillis(500))` is the core of the Java Kafka
  client's design: it's a **blocking pull**, not a push/event callback. It
  blocks up to 500ms, returns whatever records are available (possibly zero),
  and also transparently handles consumer-group heartbeats/rebalancing
  internally. There is no `async`/`await` here — this entire loop runs
  synchronously on the main thread forever. The closest .NET shape is
  Confluent.Kafka's `consumer.Consume(TimeSpan)`, which is similarly a
  blocking call inside a `while(true)` loop rather than awaitable.
- `for (var record : records)` — `ConsumerRecords` is `Iterable`, so this is
  a `foreach`-equivalent; each `record.value()` is the raw JSON string,
  `record.key()` is the `driverId` used for partitioning.
- The 500ms poll timeout is *unrelated* to the 60s window — it's just how
  often the loop checks for new messages. `windowBuffer.flushDueWindows()`
  is called every iteration (so up to twice a second) purely so windows get
  flushed close to on-time without needing a separate timer thread.

**[WindowBuffer.addEvent() / flushDueWindows()](telematics-processor/src/main/java/com/example/telematics/processor/WindowBuffer.java)**
```java
buffer.computeIfAbsent(driverId, id -> new ArrayList<>()).add(event);
windowStart.computeIfAbsent(driverId, id -> Instant.now());
```
- `ConcurrentHashMap.computeIfAbsent(key, fn)` is "get or add" — equivalent
  to `ConcurrentDictionary<K,V>.GetOrAdd(key, factory)` in .NET. Here it's
  used to lazily create a driver's list/window-start the first time an event
  for that `driverId` arrives.
- `buffer.put(driverId, new ArrayList<>())` in `flushDueWindows()` does an
  atomic swap: grab the old list (returned by `put`), replace it with a
  fresh empty one, so the next 60s of events accumulate separately. This is
  the same "snapshot and reset" trick you'd write with `Interlocked.Exchange`
  in C#, just expressed via `Map.put`'s return value.
- `WindowFlushHandler` is a single-method interface (`@FunctionalInterface`-
  shaped, though not annotated) — structurally identical to a C# `delegate`.
  The lambda passed in from `TelematicsProcessorApp` (`(driverId, start, end, events) -> onWindowFlush(...)`)
  is just a method reference closure, same as assigning a lambda to an
  `Action<...>` delegate.
- Because `flushDueWindows()` only runs when the poll loop calls it, this is
  *wall-clock-approximate* windowing, not exact-deadline. Acceptable for a
  POC; a real system would use Kafka Streams' or Flink's windowing.

**[OpenAIClassifier.classify()](telematics-processor/src/main/java/com/example/telematics/processor/OpenAIClassifier.java)**
```java
ChatCompletionCreateParams params = ChatCompletionCreateParams.builder()
        .model(ChatModel.of("gpt-4o"))
        .addSystemMessage(SYSTEM_PROMPT)
        .addUserMessage(userPrompt)
        .build();
ChatCompletion completion = client.chat().completions().create(params);
```
- This is the `openai-java` SDK's builder pattern — analogous to fluent
  builders you'd see in .NET SDKs, just without `with`-expressions. `.build()`
  finalizes an immutable params object.
- `client.chat().completions().create(params)` is a **synchronous, blocking**
  HTTPS call (it's backed by OkHttp under the hood) — there's no `async`
  variant used here, so this call blocks the processor's main loop until
  GPT-4o responds. That's a real consequence: while classifying one driver's
  window, the poll loop isn't running, so incoming Kafka records queue up
  broker-side until the next `poll()`. Fine for a 2-driver POC, would need a
  worker-thread/async redesign at scale.
- `completion.choices().get(0).message().content().orElse("")` — chains into
  the first choice's message content; `.orElse("")` is `Optional`'s
  null-coalescing equivalent to C#'s `?? ""`.
- `stripCodeFences()` defensively strips ` ```json ... ``` ` wrapping in case
  the model ignores "no markdown" — plain string manipulation, nothing
  Kafka/Java-specific.

**[AlertService.report()](telematics-processor/src/main/java/com/example/telematics/processor/AlertService.java)**
- Plain branching + `System.out.printf` (Java's `Console.Write`/`string.Format`
  combo) — no Kafka/async concerns here, this is the terminal sink.
