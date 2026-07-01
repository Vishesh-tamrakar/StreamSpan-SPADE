package core.event;

public class CompletedEvent {
    public final String eventId;
    public final long startEventTime;
    public final long endEventTime;
    public final long startDelay;
    public final long endDelay;
    public final long spanDuration;
    public final long startProcessingTime;
    public final long endProcessingTime;
    public final long processingCompletionTime;

    public CompletedEvent(IncompleteEvent start, SignalEvent endSignal) {
        this.eventId = start.eventId;
        this.startEventTime = start.startEventTime;
        this.endEventTime = endSignal.getTimestampEpoch();
        this.startDelay = start.startDelay;
        this.endDelay = endSignal.simulated_delay;
        this.spanDuration = this.endEventTime - this.startEventTime;
        this.startProcessingTime = start.startProcessingTime;
        this.endProcessingTime = System.currentTimeMillis();
        this.processingCompletionTime = this.endProcessingTime - this.startProcessingTime;
    }
}
