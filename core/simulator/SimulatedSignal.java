package core.simulator;

import core.event.SignalEvent;
import java.time.Instant;

public class SimulatedSignal extends SignalEvent {
    public final long arrivalTime; // arrival/processing time in milliseconds
    public final long epochMillis; // event time in milliseconds

    public SimulatedSignal(String eventId, String type, long timestamp, long arrivalTime, long delay) {
        this.event_id = eventId;
        this.signal_type = type;
        this.timestamp = Instant.ofEpochMilli(timestamp).toString();
        this.simulated_delay = delay;
        this.arrivalTime = arrivalTime;
        this.epochMillis = timestamp;
    }
}
