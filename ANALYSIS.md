# Real-Time Feature Pipeline Analysis

## Batch vs. Streaming Divergence

### Overview
When computing the same features via batch processing vs. our streaming pipeline,
several key differences emerge. Here we compare results using a static dataset
of events captured from the Kafka producer.

### Methodology
A batch script using Pandas was run on a snapshot of events exported from
the `user-events` Kafka topic. The same features (click_rate, avg_dwell_time,
engagement_rate) were computed using standard groupby/window operations.

### Key Divergences Found

**1. Window Boundary Semantics**
Streaming (Flink) uses strict event-time tumbling windows aligned to the Unix epoch
(e.g., 00:00–01:00, 01:00–02:00 UTC). Batch processing over the same data using
Pandas resample() produces the same boundaries only if the timestamp index is
properly set. Without this, batch results may reflect different groupings.

**2. Late Event Handling**
The streaming pipeline with a 30-second watermark tolerance incorporates late
events that arrive within 30 seconds of their event time. In batch processing,
all events are present from the start, so there is no concept of "lateness" —
every event contributes to its correct window regardless of arrival order.

This means batch features will typically be slightly more accurate for historical
data, as they capture all late events. Streaming features reflect only what was
known at watermark advance time.

**3. Partial Window Results**
The streaming pipeline emits features only when a window closes (triggered by
watermark). A batch job sees the entire dataset at once. For the most recent
(incomplete) window, streaming produces no result while batch does — creating
a temporal gap in feature availability.

**4. Implications for ML Models**
- Models trained on batch features may see slightly different distributions than
  the streaming features they will be served at inference time (training-serving skew).
- The ~30-second watermark lag means streaming features reflect data that is at
  least 30 seconds old at time of computation.
- For time-sensitive applications (fraud detection), this lag is acceptable.
  For batch-trained models, the feature distributions are nearly identical at
  the hourly granularity used here.

---

## Late Event Handling

### Watermark Strategy
The Flink pipeline uses `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(30))`.

This means:
- Flink will wait 30 seconds past an observed event timestamp before considering
  that point in time "complete" and closing windows ending before it.
- Events arriving up to 30 seconds late **will be incorporated** into the correct
  window before it closes.
- Events arriving **more than 30 seconds late** will be dropped and counted as
  late events.

### Evidence of Late Event Processing
The data producer deliberately sends ~5% of events with timestamps 35–90 seconds
in the past. Events between 35–30 = 5 seconds in the future relative to the
current watermark (i.e., 30–35 seconds late) are accepted; events older than
30 seconds behind the watermark are dropped.

**Observed Metrics (from dashboard):**
- Late events dropped counter increments when events arrive >30s behind watermark.
- The watermark lag display shows ~30–35 seconds, confirming the strategy is active.
- Feature freshness shows updates occurring after each 1-hour window closes.

### What Happens to Truly Late Events?
If an event arrives after its window has already been closed and emitted results,
it is silently dropped by Flink (counted in the late events metric). The window
result is NOT recomputed. This is by design — correctness is bounded by the
watermark tolerance chosen at pipeline configuration time.

To handle extremely late events (e.g., from network partitions), Flink supports
`allowedLateness()` which keeps the window state alive for an additional duration
and recomputes results. This was not used here to keep the pipeline simple, but
would be appropriate for production systems where data SLAs require handling
events up to several hours late.

### Trade-offs of the 30-Second Window
- **Too small**: More late events get dropped; fresher features but less accurate.
- **Too large**: Features are delayed by the watermark period; more accurate but
  higher latency.
- **30 seconds** is appropriate for our use case: real-time recommendation where
  features minutes old are still highly relevant, but we need output within
  seconds of window close.