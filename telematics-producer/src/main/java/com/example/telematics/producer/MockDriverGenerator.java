package com.example.telematics.producer;

import com.example.telematics.common.model.TelematicsEvent;

import java.util.concurrent.ThreadLocalRandom;

public final class MockDriverGenerator {

    private MockDriverGenerator() {
    }

    public static TelematicsEvent nextNormalEvent(String tripId) {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        TelematicsEvent event = new TelematicsEvent();
        event.setDriverId("DRV-001");
        event.setTripId(tripId);
        event.setTimestamp(System.currentTimeMillis());
        event.setRoadType("highway");
        event.setSpeedLimitMph(65);
        event.setSpeedMph(rnd.nextDouble(58, 65));
        event.setAccelerationG(rnd.nextDouble(0.1, 0.2));
        event.setBrakingG(rnd.nextDouble(0.1, 0.2));
        event.setSteeringAngleDegrees(rnd.nextDouble(5, 15));
        event.setPhoneScreenPickups(0);
        event.setPhoneAppUsage("none");
        event.setTimeOfDay("morning");
        event.setWeatherCondition("clear");
        return event;
    }

    public static TelematicsEvent nextDistractedEvent(String tripId) {
        ThreadLocalRandom rnd = ThreadLocalRandom.current();
        TelematicsEvent event = new TelematicsEvent();
        event.setDriverId("DRV-002");
        event.setTripId(tripId);
        event.setTimestamp(System.currentTimeMillis());
        event.setRoadType("highway");
        event.setSpeedLimitMph(65);
        event.setSpeedMph(rnd.nextDouble(70, 78));
        event.setAccelerationG(rnd.nextDouble(0.2, 0.4));
        event.setBrakingG(rnd.nextDouble(0.3, 0.6));
        event.setSteeringAngleDegrees(rnd.nextDouble(20, 40));
        event.setPhoneScreenPickups(rnd.nextInt(2, 4));
        event.setPhoneAppUsage("social");
        event.setTimeOfDay("morning");
        event.setWeatherCondition("clear");
        return event;
    }
}
