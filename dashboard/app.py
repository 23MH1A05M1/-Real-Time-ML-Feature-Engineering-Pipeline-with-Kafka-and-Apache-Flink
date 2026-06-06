"""
Real-Time Feature Engineering Dashboard
Flask + SocketIO backend that reads from Kafka feature-store
and pushes live updates to the browser.
"""
import os
import json
import logging
import threading
import time
from datetime import datetime, timezone
from collections import defaultdict

from flask import Flask, render_template, request, jsonify
from flask_socketio import SocketIO, emit
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = Flask(__name__)
app.config['SECRET_KEY'] = 'realtime-feature-pipeline-secret'
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='eventlet')

# --- Configuration ---
KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
FEATURE_STORE_TOPIC = os.environ.get('FEATURE_STORE_TOPIC', 'feature-store')
METRICS_TOPIC = os.environ.get('METRICS_TOPIC', 'flink-metrics')

# --- In-memory feature store ---
# Structure: {entity_id: {feature_name: {value, computed_at}}}
feature_cache = defaultdict(dict)
pipeline_metrics = {
    'late_events_dropped': 0,
    'total_features_computed': 0,
    'last_watermark': None,
    'watermark_lag_seconds': None,
    'features_per_minute': 0,
    'pipeline_status': 'starting',
}
feature_update_times = defaultdict(dict)  # Tracks when each feature was last updated
feature_count_history = []  # For computing features/minute


def create_kafka_consumer(topics, group_id):
    """Create Kafka consumer with retry logic."""
    for attempt in range(30):
        try:
            consumer = KafkaConsumer(
                *topics,
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                group_id=group_id,
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                consumer_timeout_ms=1000,
            )
            logger.info(f"✅ Kafka consumer connected for topics: {topics}")
            return consumer
        except NoBrokersAvailable as e:
            logger.warning(f"⏳ Attempt {attempt+1}/30 - Kafka not available: {e}")
            time.sleep(5)
    raise RuntimeError("Could not connect to Kafka after 30 attempts")


def feature_store_consumer_thread():
    """Background thread: consumes feature-store topic and updates cache."""
    logger.info("🔄 Starting feature store consumer thread...")
    consumer = create_kafka_consumer([FEATURE_STORE_TOPIC], 'dashboard-feature-consumer')
    pipeline_metrics['pipeline_status'] = 'running'

    while True:
        try:
            for message in consumer:
                try:
                    record = message.value
                    if not isinstance(record, dict):
                        continue

                    entity_id = record.get('entity_id', '')
                    feature_name = record.get('feature_name', '')
                    feature_value = record.get('feature_value')
                    computed_at = record.get('computed_at', '')

                    if entity_id and feature_name:
                        # Update cache
                        feature_cache[entity_id][feature_name] = {
                            'value': feature_value,
                            'computed_at': computed_at
                        }
                        feature_update_times[entity_id][feature_name] = datetime.now(timezone.utc)
                        pipeline_metrics['total_features_computed'] += 1
                        feature_count_history.append(time.time())

                        # Clean up old history entries (older than 1 minute)
                        cutoff = time.time() - 60
                        while feature_count_history and feature_count_history[0] < cutoff:
                            feature_count_history.pop(0)

                        pipeline_metrics['features_per_minute'] = len(feature_count_history)

                        # Emit update to connected clients
                        socketio.emit('feature_update', {
                            'entity_id': entity_id,
                            'feature_name': feature_name,
                            'feature_value': feature_value,
                            'computed_at': computed_at
                        })

                except Exception as e:
                    logger.error(f"Error processing feature record: {e}")

        except Exception as e:
            logger.error(f"Consumer error: {e}")
            time.sleep(5)


def metrics_consumer_thread():
    """Background thread: consumes Flink metrics topic."""
    logger.info("🔄 Starting metrics consumer thread...")
    try:
        consumer = create_kafka_consumer([METRICS_TOPIC], 'dashboard-metrics-consumer')
        while True:
            try:
                for message in consumer:
                    try:
                        record = message.value
                        if isinstance(record, dict):
                            if 'late_events_dropped' in record:
                                pipeline_metrics['late_events_dropped'] = record['late_events_dropped']
                            if 'watermark_ms' in record:
                                wm_ms = record['watermark_ms']
                                pipeline_metrics['last_watermark'] = wm_ms
                                now_ms = int(datetime.now(timezone.utc).timestamp() * 1000)
                                lag = (now_ms - wm_ms) / 1000
                                pipeline_metrics['watermark_lag_seconds'] = round(lag, 1)
                    except Exception as e:
                        logger.error(f"Error processing metric: {e}")
            except Exception as e:
                logger.error(f"Metrics consumer error: {e}")
                time.sleep(5)
    except Exception as e:
        logger.error(f"Could not start metrics consumer: {e}")


def simulate_watermark_metrics():
    """
    Simulates watermark and late event metrics for the dashboard.
    In production, Flink would publish these. Here we compute estimates.
    """
    while True:
        try:
            # Estimate watermark lag based on feature freshness
            now = datetime.now(timezone.utc)
            all_computed_ats = []
            for entity_features in feature_cache.values():
                for feat_data in entity_features.values():
                    ca = feat_data.get('computed_at', '')
                    if ca:
                        try:
                            ca_dt = datetime.fromisoformat(ca.replace('Z', '+00:00'))
                            all_computed_ats.append(ca_dt)
                        except Exception:
                            pass

            if all_computed_ats:
                latest = max(all_computed_ats)
                lag = (now - latest).total_seconds()
                pipeline_metrics['watermark_lag_seconds'] = round(lag, 1)
                pipeline_metrics['last_watermark'] = latest.isoformat()

            # Emit metrics update
            socketio.emit('metrics_update', pipeline_metrics)

        except Exception as e:
            logger.error(f"Metrics simulation error: {e}")

        time.sleep(3)


# ============================================================
# Flask Routes
# ============================================================

@app.route('/')
def index():
    return render_template('index.html')


@app.route('/api/features/<entity_id>')
def get_features(entity_id):
    """Return all features for a given entity ID."""
    features = feature_cache.get(entity_id, {})
    result = []
    for feature_name, data in features.items():
        last_update = feature_update_times.get(entity_id, {}).get(feature_name)
        freshness_seconds = None
        if last_update:
            freshness_seconds = round(
                (datetime.now(timezone.utc) - last_update).total_seconds(), 1
            )
        result.append({
            'feature_name': feature_name,
            'feature_value': data.get('value'),
            'computed_at': data.get('computed_at'),
            'freshness_seconds': freshness_seconds
        })

    # Also search for affinity features (e.g., user_001_sci-fi)
    affinity_prefix = entity_id + '_'
    for cache_key, features_data in feature_cache.items():
        if cache_key.startswith(affinity_prefix):
            category = cache_key[len(affinity_prefix):]
            for feature_name, data in features_data.items():
                result.append({
                    'feature_name': f"category_affinity_{category}",
                    'feature_value': data.get('value'),
                    'computed_at': data.get('computed_at'),
                    'freshness_seconds': None
                })

    return jsonify({'entity_id': entity_id, 'features': result})


@app.route('/api/metrics')
def get_metrics():
    """Return current pipeline metrics."""
    return jsonify(pipeline_metrics)


@app.route('/api/entities')
def get_entities():
    """Return list of all known entity IDs."""
    return jsonify({'entities': list(feature_cache.keys())[:50]})


# ============================================================
# SocketIO Events
# ============================================================

@socketio.on('connect')
def on_connect():
    logger.info(f"Client connected: {request.sid}")
    # Send current state to newly connected client
    emit('initial_state', {
        'feature_count': pipeline_metrics['total_features_computed'],
        'entities': list(feature_cache.keys())[:20],
        'metrics': pipeline_metrics
    })


@socketio.on('subscribe_entity')
def on_subscribe_entity(data):
    entity_id = data.get('entity_id', '')
    features = feature_cache.get(entity_id, {})
    emit('entity_features', {
        'entity_id': entity_id,
        'features': [
            {
                'feature_name': fn,
                'feature_value': fd.get('value'),
                'computed_at': fd.get('computed_at')
            }
            for fn, fd in features.items()
        ]
    })


# ============================================================
# Start Background Threads
# ============================================================

def start_background_threads():
    t1 = threading.Thread(target=feature_store_consumer_thread, daemon=True)
    t2 = threading.Thread(target=metrics_consumer_thread, daemon=True)
    t3 = threading.Thread(target=simulate_watermark_metrics, daemon=True)
    t1.start()
    t2.start()
    t3.start()
    logger.info("✅ Background threads started")


if __name__ == '__main__':
    logger.info("🚀 Starting Real-Time Feature Dashboard...")
    start_background_threads()
    socketio.run(app, host='0.0.0.0', port=8050, debug=False)