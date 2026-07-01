package core.event;

public class IncompleteEvent {
    public final String eventId;
    public final long startEventTime;
    public final long startDelay;
    public final long startProcessingTime;

    public IncompleteEvent(String eventId, long startEventTime, long startDelay, long startProcessingTime) {
        this.eventId = eventId;
        this.startEventTime = startEventTime;
        this.startDelay = startDelay;
        this.startProcessingTime = startProcessingTime;
    }
}
