package core.event;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import java.io.Serializable;
import java.time.Instant;

@JsonIgnoreProperties(ignoreUnknown = true)
public class SignalEvent implements Serializable {
    private static final long serialVersionUID = 1L;

    public String event_id;
    public String signal_type; // "START" or "END"
    public String timestamp;   // ISO string
    public long simulated_delay; // Delay injected by the simulator
    
    public long getTimestampEpoch() {
        try {
            return Instant.parse(timestamp).toEpochMilli();
        } catch (Exception e) {
            return 0L;
        }
    }

    public boolean isStart() {
        return "START".equalsIgnoreCase(signal_type) || "0".equals(signal_type);
    }

    public boolean isEnd() {
        return "END".equalsIgnoreCase(signal_type) || "1".equals(signal_type);
    }
}
