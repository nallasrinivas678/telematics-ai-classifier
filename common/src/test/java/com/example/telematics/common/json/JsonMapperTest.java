package com.example.telematics.common.json;

import com.example.telematics.common.model.TelematicsEvent;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;

class JsonMapperTest {

    @Test
    void roundTripsTelematicsEvent() throws IOException {
        TelematicsEvent event = new TelematicsEvent();
        event.setDriverId("DRV-001");
        event.setTripId("trip-1");
        event.setTimestamp(1700000000000L);
        event.setRoadType("highway");
        event.setSpeedLimitMph(65);
        event.setSpeedMph(60.5);
        event.setAccelerationG(0.15);
        event.setBrakingG(0.12);
        event.setSteeringAngleDegrees(8.0);
        event.setPhoneScreenPickups(0);
        event.setPhoneAppUsage("none");
        event.setTimeOfDay("morning");
        event.setWeatherCondition("clear");

        String json = JsonMapper.get().writeValueAsString(event);
        TelematicsEvent roundTripped = JsonMapper.get().readValue(json, TelematicsEvent.class);

        assertEquals(event.getDriverId(), roundTripped.getDriverId());
        assertEquals(event.getSpeedMph(), roundTripped.getSpeedMph());
        assertEquals(event.getPhoneAppUsage(), roundTripped.getPhoneAppUsage());
    }
}
