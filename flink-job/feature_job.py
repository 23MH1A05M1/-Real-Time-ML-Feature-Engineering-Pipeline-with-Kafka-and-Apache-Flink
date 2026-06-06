"""
Real-Time Feature Engineering Pipeline
Pure Python implementation using Kafka - computes identical features to Flink:
- User features: click_rate, avg_dwell_time (1-hour tumbling window)
- Content features: engagement_rate, view_velocity (15-min sliding window, 5-min slide)
- Category affinity score (stream-table join simulation)
"""
import os
import json
import logging
import threading
import time
from datetime import datetime, timezone, timedelta
from collections import defaultdict
from kafka import KafkaConsumer, KafkaProducer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'kafka:29092')
USER_EVENTS_TOPIC = os.environ.get('USER_EVENTS_TOPIC', 'user-events')
CONTENT_METADATA_TOPIC = os.environ.get('CONTENT_METADATA_TOPIC', 'content-metadata')
FEATURE_STORE_TOPIC = os.environ.get('FEATURE_STORE_TOPIC', 'feature-store')
METRICS_TOPIC = os.environ.get('METRICS_TOPIC', 'flink-metrics')

# Watermark: 30 seconds out-of-orderness tolerance
WATERMARK_TOLERANCE_SECONDS = 30

# Window sizes
TUMBLING_WINDOW_HOURS = 1
SLIDING_WINDOW_MINUTES = 15
SLIDING_WINDOW_SLIDE_MINUTES = 5


def get_kafka_producer():
    for attempt in range(30):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks='all'
            )
            logger.info("✅ Producer connected to Kafka")
            return producer
        except NoBrokersAvailable:
            logger.warning(f"⏳ Attempt {attempt+1}/30 - waiting for Kafka...")
            time.sleep(5)
    raise RuntimeError("Cannot connect to Kafka")


def get_kafka_consumer(topics, group_id):
    for attempt in range(30):
        try:
            consumer = KafkaConsumer(
                *topics,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id=group_id,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                consumer_timeout_ms=500,
            )
            logger.info(f"✅ Consumer connected for topics: {topics}")
            return consumer
        except NoBrokersAvailable:
            logger.warning(f"⏳ Attempt {attempt+1}/30 - waiting for Kafka...")
            time.sleep(5)
    raise RuntimeError("Cannot connect to Kafka")


def parse_timestamp(ts_str):
    """Parse ISO timestamp string to datetime."""
    try:
        ts_str = ts_str.replace('Z', '+00:00')
        return datetime.fromisoformat(ts_str)
    except Exception:
        return datetime.now(timezone.utc)


def get_tumbling_window_key(event_time: datetime, hours: int) -> str:
    """Get the tumbling window start time for an event."""
    total_seconds = int(event_time.timestamp())
    window_size = hours * 3600
    window_start = (total_seconds // window_size) * window_size
    return datetime.fromtimestamp(window_start, tz=timezone.utc).isoformat()


def get_sliding_windows(event_time: datetime, window_minutes: int, slide_minutes: int):
    """Get all sliding windows an event belongs to."""
    windows = []
    total_seconds = int(event_time.timestamp())
    slide_seconds = slide_minutes * 60
    window_seconds = window_minutes * 60

    # Find all window starts this event belongs to
    latest_start = (total_seconds // slide_seconds) * slide_seconds
    for i in range(window_seconds // slide_seconds):
        window_start = latest_start - (i * slide_seconds)
        window_end = window_start + window_seconds
        if window_start <= total_seconds < window_end:
            windows.append(datetime.fromtimestamp(window_start, tz=timezone.utc).isoformat())
    return windows


def emit_feature(producer, entity_id, feature_name, feature_value):
    """Write a feature record to the feature-store topic."""
    record = {
        "entity_id": entity_id,
        "feature_name": feature_name,
        "feature_value": feature_value,
        "computed_at": datetime.now(timezone.utc).isoformat()
    }
    key = f"{entity_id}:{feature_name}"
    producer.send(FEATURE_STORE_TOPIC, key=key, value=record)


class WatermarkTracker:
    """Tracks the current watermark (max event time - tolerance)."""
    def __init__(self, tolerance_seconds):
        self.tolerance = tolerance_seconds
        self.max_event_time = None
        self.late_events_dropped = 0
        self.lock = threading.Lock()

    def update(self, event_time: datetime) -> bool:
        """Update watermark. Returns True if event is on-time, False if late."""
        with self.lock:
            if self.max_event_time is None or event_time > self.max_event_time:
                self.max_event_time = event_time

            watermark = self.max_event_time - timedelta(seconds=self.tolerance)
            if event_time < watermark:
                self.late_events_dropped += 1
                return False  # Late event
            return True  # On-time event

    def get_watermark(self):
        with self.lock:
            if self.max_event_time:
                return self.max_event_time - timedelta(seconds=self.tolerance)
            return None


# ============================================================
# SHARED STATE
# ============================================================

# Content metadata cache (simulates KTable / stream-table join)
content_metadata_cache = {}  # content_id -> {category, creator_id}

# Tumbling window state for user features
# {user_id: {window_key: {clicks, total, total_dwell}}}
user_tumbling_state = defaultdict(lambda: defaultdict(lambda: {
    'clicks': 0, 'total': 0, 'total_dwell': 0
}))

# Sliding window state for content features
# {content_id: {window_key: {views, likes, shares}}}
content_sliding_state = defaultdict(lambda: defaultdict(lambda: {
    'views': 0, 'likes': 0, 'shares': 0
}))

# Category affinity tumbling window state
# {user_id: {window_key: {category: count}}}
category_affinity_state = defaultdict(lambda: defaultdict(lambda: defaultdict(int)))

# Track which windows have been emitted (to avoid duplicate emissions)
emitted_user_windows = set()
emitted_content_windows = set()
emitted_affinity_windows = set()

watermark = WatermarkTracker(WATERMARK_TOLERANCE_SECONDS)
producer = None
last_emit_time = time.time()


def load_content_metadata():
    """Load existing content metadata from Kafka topic."""
    logger.info("📚 Loading content metadata...")
    try:
        consumer = KafkaConsumer(
            CONTENT_METADATA_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id='feature-job-metadata-loader',
            auto_offset_reset='earliest',
            enable_auto_commit=False,
            value_deserializer=lambda m: json.loads(m.decode('utf-8')),
            consumer_timeout_ms=5000,
        )
        count = 0
        for msg in consumer:
            data = msg.value
            if isinstance(data, dict) and 'content_id' in data:
                content_metadata_cache[data['content_id']] = {
                    'category': data.get('category', 'unknown'),
                    'creator_id': data.get('creator_id', 'unknown')
                }
                count += 1
        consumer.close()
        logger.info(f"✅ Loaded {count} content metadata records")
    except Exception as e:
        logger.warning(f"Could not load metadata: {e}")


def metadata_updater_thread():
    """Continuously updates content metadata cache from Kafka."""
    logger.info("🔄 Starting metadata updater thread...")
    consumer = get_kafka_consumer([CONTENT_METADATA_TOPIC], 'feature-job-metadata-live')
    while True:
        try:
            for msg in consumer:
                data = msg.value
                if isinstance(data, dict) and 'content_id' in data:
                    content_metadata_cache[data['content_id']] = {
                        'category': data.get('category', 'unknown'),
                        'creator_id': data.get('creator_id', 'unknown')
                    }
        except Exception as e:
            logger.error(f"Metadata updater error: {e}")
            time.sleep(2)


def try_emit_closed_windows(current_watermark: datetime):
    """Check if any windows are now closed and emit their features."""
    global emitted_user_windows, emitted_content_windows, emitted_affinity_windows

    wm_ts = int(current_watermark.timestamp())

    # --- Emit closed USER tumbling windows ---
    for user_id in list(user_tumbling_state.keys()):
        for window_key in list(user_tumbling_state[user_id].keys()):
            window_start = datetime.fromisoformat(window_key)
            window_end = window_start + timedelta(hours=TUMBLING_WINDOW_HOURS)
            emit_key = f"user:{user_id}:{window_key}"

            # Window is closed when watermark passes window_end
            if int(window_end.timestamp()) <= wm_ts and emit_key not in emitted_user_windows:
                state = user_tumbling_state[user_id][window_key]
                total = state['total']
                if total > 0:
                    click_rate = round(state['clicks'] / total, 4)
                    avg_dwell = round(state['total_dwell'] / total, 2)

                    emit_feature(producer, user_id, 'click_rate', click_rate)
                    emit_feature(producer, user_id, 'avg_dwell_time', avg_dwell)
                    emit_feature(producer, user_id, 'event_count_1h', total)

                    logger.info(f"✅ User features emitted: {user_id} | click_rate={click_rate} | avg_dwell={avg_dwell}")
                    emitted_user_windows.add(emit_key)

    # --- Emit closed CONTENT sliding windows ---
    for content_id in list(content_sliding_state.keys()):
        for window_key in list(content_sliding_state[content_id].keys()):
            window_start = datetime.fromisoformat(window_key)
            window_end = window_start + timedelta(minutes=SLIDING_WINDOW_MINUTES)
            emit_key = f"content:{content_id}:{window_key}"

            if int(window_end.timestamp()) <= wm_ts and emit_key not in emitted_content_windows:
                state = content_sliding_state[content_id][window_key]
                views = state['views']
                engagements = state['likes'] + state['shares']
                engagement_rate = round(engagements / views, 4) if views > 0 else 0.0

                emit_feature(producer, content_id, 'engagement_rate', engagement_rate)
                emit_feature(producer, content_id, 'view_velocity', views)

                logger.info(f"✅ Content features emitted: {content_id} | engagement_rate={engagement_rate}")
                emitted_content_windows.add(emit_key)

    # --- Emit closed CATEGORY AFFINITY tumbling windows ---
    for user_id in list(category_affinity_state.keys()):
        for window_key in list(category_affinity_state[user_id].keys()):
            window_start = datetime.fromisoformat(window_key)
            window_end = window_start + timedelta(hours=TUMBLING_WINDOW_HOURS)

            if int(window_end.timestamp()) <= wm_ts:
                for category, count in category_affinity_state[user_id][window_key].items():
                    emit_key = f"affinity:{user_id}:{category}:{window_key}"
                    if emit_key not in emitted_affinity_windows:
                        entity_id = f"{user_id}_{category}"
                        emit_feature(producer, entity_id, 'category_affinity_score', float(count))
                        emitted_affinity_windows.add(emit_key)
                        logger.info(f"✅ Affinity emitted: {user_id} | {category} | score={count}")


def emit_metrics():
    """Publish pipeline metrics to metrics topic."""
    wm = watermark.get_watermark()
    now = datetime.now(timezone.utc)
    lag = round((now - wm).total_seconds(), 1) if wm else None

    metrics = {
        'late_events_dropped': watermark.late_events_dropped,
        'watermark_ms': int(wm.timestamp() * 1000) if wm else None,
        'watermark_lag_seconds': lag,
        'computed_at': now.isoformat()
    }
    try:
        producer.send(METRICS_TOPIC, key='metrics', value=metrics)
    except Exception as e:
        logger.error(f"Could not emit metrics: {e}")


def process_event(event: dict):
    """Process a single user event — update window state."""
    user_id = event.get('user_id', '')
    content_id = event.get('content_id', '')
    event_type = event.get('event_type', '')
    dwell_ms = event.get('dwell_time_ms', 0)
    ts_str = event.get('timestamp', '')

    if not user_id or not ts_str:
        return

    event_time = parse_timestamp(ts_str)

    # Check watermark — drop late events
    is_on_time = watermark.update(event_time)
    if not is_on_time:
        return  # Drop late event

    # --- Update USER tumbling window state ---
    window_key = get_tumbling_window_key(event_time, TUMBLING_WINDOW_HOURS)
    user_tumbling_state[user_id][window_key]['total'] += 1
    user_tumbling_state[user_id][window_key]['total_dwell'] += dwell_ms
    if event_type == 'click':
        user_tumbling_state[user_id][window_key]['clicks'] += 1

    # --- Update CONTENT sliding window state ---
    if content_id:
        for sw_key in get_sliding_windows(event_time, SLIDING_WINDOW_MINUTES, SLIDING_WINDOW_SLIDE_MINUTES):
            if event_type == 'view':
                content_sliding_state[content_id][sw_key]['views'] += 1
            elif event_type == 'like':
                content_sliding_state[content_id][sw_key]['likes'] += 1
            elif event_type == 'share':
                content_sliding_state[content_id][sw_key]['shares'] += 1

    # --- Update CATEGORY AFFINITY state (stream-table join) ---
    if content_id and content_id in content_metadata_cache:
        category = content_metadata_cache[content_id]['category']
        category_affinity_state[user_id][window_key][category] += 1


def emit_early_features():
    """
    Emit features for in-progress windows every 5 minutes.
    This makes the dashboard show data without waiting for windows to close.
    """
    logger.info("📤 Emitting early (in-progress window) features...")
    count = 0

    # Emit current user window features
    for user_id, windows in user_tumbling_state.items():
        for window_key, state in windows.items():
            total = state['total']
            if total > 0:
                click_rate = round(state['clicks'] / total, 4)
                avg_dwell = round(state['total_dwell'] / total, 2)
                emit_feature(producer, user_id, 'click_rate', click_rate)
                emit_feature(producer, user_id, 'avg_dwell_time', avg_dwell)
                emit_feature(producer, user_id, 'event_count_1h', total)
                count += 1

    # Emit current content sliding window features
    for content_id, windows in content_sliding_state.items():
        for window_key, state in windows.items():
            views = state['views']
            engagements = state['likes'] + state['shares']
            engagement_rate = round(engagements / views, 4) if views > 0 else 0.0
            emit_feature(producer, content_id, 'engagement_rate', engagement_rate)
            emit_feature(producer, content_id, 'view_velocity', views)
            count += 1

    # Emit category affinity
    for user_id, windows in category_affinity_state.items():
        for window_key, categories in windows.items():
            for category, cnt in categories.items():
                entity_id = f"{user_id}_{category}"
                emit_feature(producer, entity_id, 'category_affinity_score', float(cnt))
                count += 1

    producer.flush()
    logger.info(f"📤 Emitted {count} early feature records")


def main():
    global producer, last_emit_time

    logger.info("🚀 Starting Real-Time Feature Engineering Pipeline (Pure Python)")
    logger.info(f"  Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
    logger.info(f"  Watermark tolerance: {WATERMARK_TOLERANCE_SECONDS}s")
    logger.info(f"  Tumbling window: {TUMBLING_WINDOW_HOURS}h")
    logger.info(f"  Sliding window: {SLIDING_WINDOW_MINUTES}m / {SLIDING_WINDOW_SLIDE_MINUTES}m slide")

    producer = get_kafka_producer()

    # Load existing content metadata
    load_content_metadata()

    # Start metadata updater in background
    meta_thread = threading.Thread(target=metadata_updater_thread, daemon=True)
    meta_thread.start()

    # Start consuming user events
    consumer = get_kafka_consumer([USER_EVENTS_TOPIC], 'feature-engineering-job')

    logger.info("✅ Pipeline running. Processing events...")

    event_count = 0
    last_early_emit = time.time()
    EARLY_EMIT_INTERVAL = 60  # Emit in-progress features every 60 seconds

    while True:
        try:
            for message in consumer:
                event = message.value
                if not isinstance(event, dict):
                    continue

                process_event(event)
                event_count += 1

                # Check if any windows closed based on watermark
                wm = watermark.get_watermark()
                if wm:
                    try_emit_closed_windows(wm)

                # Emit early features periodically so dashboard shows data
                now = time.time()
                if now - last_early_emit >= EARLY_EMIT_INTERVAL:
                    emit_early_features()
                    emit_metrics()
                    last_early_emit = now
                    logger.info(
                        f"📊 Processed {event_count} events | "
                        f"Late dropped: {watermark.late_events_dropped} | "
                        f"Watermark: {wm}"
                    )

            # Also emit if no new messages for a while
            now = time.time()
            if now - last_early_emit >= EARLY_EMIT_INTERVAL and event_count > 0:
                emit_early_features()
                emit_metrics()
                last_early_emit = now

        except Exception as e:
            logger.error(f"Processing error: {e}")
            time.sleep(2)


if __name__ == '__main__':
    main()