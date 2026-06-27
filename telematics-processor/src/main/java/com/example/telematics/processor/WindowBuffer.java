package com.example.telematics.processor;

import com.example.telematics.common.model.TelematicsEvent;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class WindowBuffer {

    public interface WindowFlushHandler {
        void onWindowFlush(String driverId, Instant windowStart, Instant windowEnd, List<TelematicsEvent> events);
    }

    private final Map<String, List<TelematicsEvent>> buffer = new ConcurrentHashMap<>();
    private final Map<String, Instant> windowStart = new ConcurrentHashMap<>();
    private final long windowSeconds;
    private final WindowFlushHandler flushHandler;

    public WindowBuffer(long windowSeconds, WindowFlushHandler flushHandler) {
        this.windowSeconds = windowSeconds;
        this.flushHandler = flushHandler;
    }

    public void addEvent(TelematicsEvent event) {
        String driverId = event.getDriverId();
        buffer.computeIfAbsent(driverId, id -> new java.util.ArrayList<>()).add(event);
        windowStart.computeIfAbsent(driverId, id -> Instant.now());
    }

    public void flushDueWindows() {
        Instant now = Instant.now();
        for (String driverId : windowStart.keySet()) {
            Instant start = windowStart.get(driverId);
            if (start != null && now.isAfter(start.plusSeconds(windowSeconds))) {
                List<TelematicsEvent> events = buffer.put(driverId, new java.util.ArrayList<>());
                windowStart.put(driverId, now);
                if (events != null && !events.isEmpty()) {
                    flushHandler.onWindowFlush(driverId, start, now, events);
                }
            }
        }
    }
}
