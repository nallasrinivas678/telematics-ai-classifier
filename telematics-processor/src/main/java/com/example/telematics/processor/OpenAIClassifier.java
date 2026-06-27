package com.example.telematics.processor;

import com.example.telematics.common.json.JsonMapper;
import com.example.telematics.common.model.TelematicsEvent;
import com.example.telematics.processor.model.RiskAssessment;
import com.openai.client.OpenAIClient;
import com.openai.client.okhttp.OpenAIOkHttpClient;
import com.openai.models.ChatModel;
import com.openai.models.chat.completions.ChatCompletion;
import com.openai.models.chat.completions.ChatCompletionCreateParams;

import java.time.Instant;
import java.util.List;

public class OpenAIClassifier {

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

    private final OpenAIClient client;

    public OpenAIClassifier() {
        String apiKey = System.getenv("OPENAI_API_KEY");
        if (apiKey == null || apiKey.isBlank()) {
            throw new IllegalStateException(
                    "OPENAI_API_KEY is not set. Add it to your .env or environment before running the classifier.");
        }
        this.client = OpenAIOkHttpClient.builder().apiKey(apiKey).build();
    }

    public RiskAssessment classify(String driverId, Instant windowStart, Instant windowEnd,
                                    List<TelematicsEvent> events) throws Exception {
        TelematicsEvent first = events.get(0);
        String userPrompt = buildUserPrompt(driverId, windowStart, windowEnd, first, events);

        ChatCompletionCreateParams params = ChatCompletionCreateParams.builder()
                .model(ChatModel.of("gpt-4o"))
                .addSystemMessage(SYSTEM_PROMPT)
                .addUserMessage(userPrompt)
                .build();

        ChatCompletion completion = client.chat().completions().create(params);
        String content = completion.choices().get(0).message().content().orElse("");

        RiskAssessment assessment = JsonMapper.get().readValue(stripCodeFences(content), RiskAssessment.class);
        assessment.setDriverId(driverId);
        assessment.setWindowStart(windowStart.toString());
        assessment.setWindowEnd(windowEnd.toString());
        return assessment;
    }

    private String buildUserPrompt(String driverId, Instant windowStart, Instant windowEnd,
                                    TelematicsEvent first, List<TelematicsEvent> events) throws Exception {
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
    }

    private String stripCodeFences(String content) {
        String trimmed = content.trim();
        if (trimmed.startsWith("```")) {
            trimmed = trimmed.replaceFirst("^```(json)?", "").trim();
            if (trimmed.endsWith("```")) {
                trimmed = trimmed.substring(0, trimmed.length() - 3).trim();
            }
        }
        return trimmed;
    }
}
