package com.example.telematics.common.model;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;

@JsonIgnoreProperties(ignoreUnknown = true)
public class TelematicsEvent {

    private String driverId;
    private String tripId;
    private long timestamp;

    private String roadType;
    private int speedLimitMph;

    private double speedMph;
    private double accelerationG;
    private double brakingG;
    private double steeringAngleDegrees;

    private int phoneScreenPickups;
    private String phoneAppUsage;

    private String timeOfDay;
    private String weatherCondition;

    public TelematicsEvent() {
    }

    public String getDriverId() {
        return driverId;
    }

    public void setDriverId(String driverId) {
        this.driverId = driverId;
    }

    public String getTripId() {
        return tripId;
    }

    public void setTripId(String tripId) {
        this.tripId = tripId;
    }

    public long getTimestamp() {
        return timestamp;
    }

    public void setTimestamp(long timestamp) {
        this.timestamp = timestamp;
    }

    public String getRoadType() {
        return roadType;
    }

    public void setRoadType(String roadType) {
        this.roadType = roadType;
    }

    public int getSpeedLimitMph() {
        return speedLimitMph;
    }

    public void setSpeedLimitMph(int speedLimitMph) {
        this.speedLimitMph = speedLimitMph;
    }

    public double getSpeedMph() {
        return speedMph;
    }

    public void setSpeedMph(double speedMph) {
        this.speedMph = speedMph;
    }

    public double getAccelerationG() {
        return accelerationG;
    }

    public void setAccelerationG(double accelerationG) {
        this.accelerationG = accelerationG;
    }

    public double getBrakingG() {
        return brakingG;
    }

    public void setBrakingG(double brakingG) {
        this.brakingG = brakingG;
    }

    public double getSteeringAngleDegrees() {
        return steeringAngleDegrees;
    }

    public void setSteeringAngleDegrees(double steeringAngleDegrees) {
        this.steeringAngleDegrees = steeringAngleDegrees;
    }

    public int getPhoneScreenPickups() {
        return phoneScreenPickups;
    }

    public void setPhoneScreenPickups(int phoneScreenPickups) {
        this.phoneScreenPickups = phoneScreenPickups;
    }

    public String getPhoneAppUsage() {
        return phoneAppUsage;
    }

    public void setPhoneAppUsage(String phoneAppUsage) {
        this.phoneAppUsage = phoneAppUsage;
    }

    public String getTimeOfDay() {
        return timeOfDay;
    }

    public void setTimeOfDay(String timeOfDay) {
        this.timeOfDay = timeOfDay;
    }

    public String getWeatherCondition() {
        return weatherCondition;
    }

    public void setWeatherCondition(String weatherCondition) {
        this.weatherCondition = weatherCondition;
    }

    @Override
    public String toString() {
        return "TelematicsEvent{" +
                "driverId='" + driverId + '\'' +
                ", tripId='" + tripId + '\'' +
                ", timestamp=" + timestamp +
                ", roadType='" + roadType + '\'' +
                ", speedLimitMph=" + speedLimitMph +
                ", speedMph=" + speedMph +
                ", accelerationG=" + accelerationG +
                ", brakingG=" + brakingG +
                ", steeringAngleDegrees=" + steeringAngleDegrees +
                ", phoneScreenPickups=" + phoneScreenPickups +
                ", phoneAppUsage='" + phoneAppUsage + '\'' +
                ", timeOfDay='" + timeOfDay + '\'' +
                ", weatherCondition='" + weatherCondition + '\'' +
                '}';
    }
}
