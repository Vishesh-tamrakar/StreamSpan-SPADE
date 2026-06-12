import random
from datetime import timedelta

class SpanDataGen:
    def __init__(self, num_events, start_time, min_span_ms, max_span_ms, delayed, events_per_sec, seed=42, scenario=None):
        self.num_events = num_events
        self.start_time = start_time
        self.min_span_ms = min_span_ms
        self.max_span_ms = max_span_ms
        self.max_delay_ms = delayed 
        self.events_per_sec = events_per_sec
        self.scenario = scenario
        
        # 1. THE SEED: This guarantees reproducible randomness. 
        if seed is not None:
            random.seed(seed)

    def _profile_bucket(self, event_index, signal_salt):
        """Deterministic 0..99 bucket used to keep A/X lateness rates stable."""
        return ((event_index * 73) + signal_salt) % 100

    def _fine_profile_bucket(self, event_index, signal_salt):
        """Deterministic 0..9999 bucket for stable mixture percentages."""
        value = ((event_index + 1) * 1103515245 + signal_salt * 12345) & 0xffffffff
        value ^= (value >> 16)
        value = (value * 2246822519) & 0xffffffff
        value ^= (value >> 13)
        return value % 10000

    def _after_warmup_region(self, event_index):
        return event_index >= max(1, int(self.num_events * 0.10))

    def _tail_burst_region(self, event_index):
        if self.num_events <= 0:
            return False
        position = event_index / float(self.num_events)
        return (
            0.35 <= position < 0.42 or
            0.62 <= position < 0.70 or
            0.84 <= position < 0.90
        )

    def _gaussian_delay(self, lo, hi):
        mean = (lo + hi) / 2.0
        stddev = (hi - lo) / 6.0
        delay = int(round(random.gauss(mean, stddev)))
        return max(lo, min(hi, delay))

    def _scenario_delay_pair(self, event_index, span_ms, delayed_rate_pct):
        # Span-level A/X profile:
        #   50% delayed START+END, 25% START-only, 25% END-only.
        # For START-only spans, only 1% are forced to have END arrive first.
        if self._fine_profile_bucket(event_index, 101) >= int(delayed_rate_pct * 100):
            return 0, 0

        profile = self._fine_profile_bucket(event_index, 211)
        if delayed_rate_pct <= 2:
            mild = (2500, 5000)
            high = (12000, 25000)
            end_only = high if self._after_warmup_region(event_index) else mild
        else:
            mild = (1000, 5000)
            high = (8000, 18000)
            end_only = (30000, 60000) if self._after_warmup_region(event_index) else high

        if profile < 5000:
            start_delay = self._gaussian_delay(*mild)
            shared_jitter = self._gaussian_delay(-200, 600)
            end_delay = max(1, start_delay + shared_jitter)
            return start_delay, end_delay

        if profile < 7500:
            end_first_cutoff = 170 if delayed_rate_pct <= 2 else 100
            end_before_start = self._fine_profile_bucket(event_index, 307) < end_first_cutoff
            if end_before_start:
                return span_ms + self._gaussian_delay(500, 2500), 0
            start_hi = max(250, min(900, span_ms - 100))
            return self._gaussian_delay(100, start_hi), 0

        end_delay = self._gaussian_delay(*end_only)
        return 0, end_delay

    def generate(self):
        events = []
        current_event_time = self.start_time
        
        ms_between_events = 1000.0 / self.events_per_sec if self.events_per_sec > 0 else 100

        for i in range(self.num_events):
            # True Event Times
            start_ts = current_event_time
            span = random.randint(self.min_span_ms, self.max_span_ms)
            end_ts = start_ts + timedelta(milliseconds=span)

            # Simulated Network Delays based on Scenarios
            if self.scenario == "A":
                start_delay, end_delay = self._scenario_delay_pair(i, span, 2)
            elif self.scenario == "B":
                if i >= 30 and i < 80:
                    start_delay = random.randint(1500, 2000)
                    end_delay = random.randint(1500, 2000)
                else:
                    start_delay = random.randint(0, 50)
                    end_delay = random.randint(0, 50)
            elif self.scenario == "C":
                if i >= 30 and i < 80:
                    start_delay = random.randint(1500, 2000)
                    end_delay = random.randint(1500, 2000)
                else:
                    start_delay = random.randint(0, 50)
                    end_delay = random.randint(0, 50)
            elif self.scenario == "D":
                if i >= 10:
                    span = 500000 
                    start_delay = random.randint(0, 50)
                    end_delay = random.randint(0, 50)
                else:
                    start_delay = random.randint(0, 50)
                    end_delay = random.randint(0, 50)
                end_ts = start_ts + timedelta(milliseconds=span)
            elif self.scenario == "E":
                start_delay = random.randint(0, 50)
                end_delay = random.randint(0, 50)
            elif self.scenario == "F":
                # Adversarial Covariance Shift (Proof of independent detector failure)
                if i >= 20000 and i < 40000:
                    # Drift Type 1: High Start Delay, Low End Delay
                    start_delay = random.randint(2000, 3000)
                    end_delay = random.randint(0, 50)
                elif i >= 60000 and i < 80000:
                    # Drift Type 2: Low Start Delay, High End Delay
                    start_delay = random.randint(0, 50)
                    end_delay = random.randint(2000, 3000)
                else:
                    start_delay = random.randint(0, 50)
                    end_delay = random.randint(0, 50)
            elif self.scenario == "X":
                start_delay, end_delay = self._scenario_delay_pair(i, span, 74)
            else:
                start_delay = random.randint(0, self.max_delay_ms)
                end_delay = random.randint(0, self.max_delay_ms)

            # The time the system will actually receive the signals
            start_arrival_time = start_ts + timedelta(milliseconds=start_delay)
            end_arrival_time = end_ts + timedelta(milliseconds=end_delay)

            # START signal
            events.append({
                "event_id": f"evt_{i}",
                "signal_type": "START",
                "timestamp": start_ts,
                "payload": {"value": random.randint(1, 100)},
                "_arrival_time": start_arrival_time, 
                "_delay_ms": start_delay 
            })

            # END signal
            events.append({
                "event_id": f"evt_{i}",
                "signal_type": "END",
                "timestamp": end_ts,
                "payload": {"value": random.randint(1, 100)},
                "_arrival_time": end_arrival_time, 
                "_delay_ms": end_delay
            })

            current_event_time += timedelta(milliseconds=ms_between_events)

        # Sort entirely by arrival time to simulate real-world out-of-order network ingestion
        events.sort(key=lambda x: x["_arrival_time"])
        
        # Print a tracking table before returning so you can debug Flink later
        if len(events) <= 400:
            self._print_tracking_table(events)
        else:
            print(f"[DATAGEN] Generated {len(events)} signals (skipped printing tracking table for performance).")

        return events

    def _print_tracking_table(self, events):
        """
        Prints a neat ground-truth table to your console.
        You can use this to manually trace if your Flink watermark is behaving correctly.
        """
        print("\n" + "="*80)
        print(" GROUND TRUTH: INGESTION ORDER (Simulating Kafka Arrival)")
        print("="*80)
        print(f"{'Arrival Time':<25} | {'Event ID':<8} | {'Type':<6} | {'Event Time (True)':<25} | {'Delay'}")
        print("-" * 80)
        
        for e in events:
            arr_str = e["_arrival_time"].strftime("%H:%M:%S.%f")[:-3]
            ev_str = e["timestamp"].strftime("%H:%M:%S.%f")[:-3]
            print(f"{arr_str:<25} | {e['event_id']:<8} | {e['signal_type']:<6} | {ev_str:<25} | +{e['_delay_ms']}ms")
        print("="*80 + "\n")
