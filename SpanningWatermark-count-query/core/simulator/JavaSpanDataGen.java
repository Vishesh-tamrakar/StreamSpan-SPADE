package core.simulator;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Random;

public class JavaSpanDataGen {
    private final int numEvents;
    private final long startTime;
    private final long minSpanMs;
    private final long maxSpanMs;
    private final long maxDelayMs;
    private final double eventsPerSec;
    private final String scenario;
    private final Random random;

    public JavaSpanDataGen(int numEvents, long startTime, long minSpanMs, long maxSpanMs, long maxDelayMs, double eventsPerSec, long seed, String scenario) {
        this.numEvents = numEvents;
        this.startTime = startTime;
        this.minSpanMs = minSpanMs;
        this.maxSpanMs = maxSpanMs;
        this.maxDelayMs = maxDelayMs;
        this.eventsPerSec = eventsPerSec;
        this.scenario = scenario;
        this.random = new Random(seed);
    }

    public List<SimulatedSignal> generate() {
        List<SimulatedSignal> signals = new ArrayList<>();
        long currentEventTime = startTime;
        double msBetweenEvents = eventsPerSec > 0 ? (1000.0 / eventsPerSec) : 100.0;

        for (int i = 0; i < numEvents; i++) {
            long startTs = currentEventTime;
            long span = minSpanMs + (minSpanMs == maxSpanMs ? 0 : Math.abs(random.nextLong() % (maxSpanMs - minSpanMs)));
            
            long startDelay;
            long endDelay;

            // Scenario logic matches DataGen.py exactly
            if ("A".equalsIgnoreCase(scenario)) {
                startDelay = random.nextInt(51);
                endDelay = random.nextInt(51);
            } else if ("B".equalsIgnoreCase(scenario) || "C".equalsIgnoreCase(scenario)) {
                // To scale the spike proportionally with numEvents (in Python it's fixed 30 to 80 for 150 events):
                // For a small or large dataset, let the spike occupy the range [30% * numEvents, 80% * numEvents]
                // or just keep it 30 to 80 for a small run, but for a 100,000 run we scale it.
                // Let's scale it to maintain proportional congestion duration.
                int spikeStart = (int) (0.2 * numEvents);
                int spikeEnd = (int) (0.4 * numEvents);
                if (i >= spikeStart && i < spikeEnd) {
                    startDelay = random.nextInt(501) + 1500;
                    endDelay = random.nextInt(501) + 1500;
                } else {
                    startDelay = random.nextInt(51);
                    endDelay = random.nextInt(51);
                }
            } else if ("D".equalsIgnoreCase(scenario)) {
                if (i >= 10) {
                    span = 500000;
                }
                startDelay = random.nextInt(51);
                endDelay = random.nextInt(51);
            } else if ("E".equalsIgnoreCase(scenario)) {
                startDelay = random.nextInt(51);
                endDelay = random.nextInt(51);
            } else {
                startDelay = random.nextInt((int) (maxDelayMs + 1));
                endDelay = random.nextInt((int) (maxDelayMs + 1));
            }

            long endTs = startTs + span;
            long startArrivalTime = startTs + startDelay;
            long endArrivalTime = endTs + endDelay;

            signals.add(new SimulatedSignal("evt_" + i, "START", startTs, startArrivalTime, startDelay));
            signals.add(new SimulatedSignal("evt_" + i, "END", endTs, endArrivalTime, endDelay));

            currentEventTime += (long) msBetweenEvents;
        }

        // Sort entirely by arrival time to simulate real-world out-of-order network ingestion
        Collections.sort(signals, Comparator.comparingLong(s -> s.arrivalTime));
        return signals;
    }
}
