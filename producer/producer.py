import json
import os
import random
import time
import logging
from datetime import datetime, timezone, timedelta
from kafka import KafkaProducer
from faker import Faker

logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
logger = logging.getLogger(__name__)

fake = Faker()

# --- Configuration from environment variables ---
KAFKA_BOOTSTRAP_SERVERS = os.environ.get('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
USER_EVENTS_TOPIC = os.environ.get('USER_EVENTS_TOPIC', 'user-events')
CONTENT_METADATA_TOPIC = os.environ.get('CONTENT_METADATA_TOPIC', 'content-metadata')
LATE_EVENT_PCT = float(os.environ.get('LATE_EVENT_PCT', '0.05'))
SIMULATION_SPEED_FACTOR = int(os.environ.get('SIMULATION_SPEED_FACTOR', '60'))

# --- Define user archetypes ---
USER_ARCHETYPES = {
    'binge_watcher': {
        'event_types': ['view', 'like', 'view', 'view', 'like', 'view'],
        'dwell_time_range': (30000, 120000),
        'events_per_minute': 8,
    },
    'news_scanner': {
        'event_types': ['view', 'click', 'view', 'click', 'skip'],
        'dwell_time_range': (2000, 10000),
        'events_per_minute': 20,
    },
    'social_sharer': {
        'event_types': ['view', 'like', 'share', 'click', 'view', 'share'],
        'dwell_time_range': (5000, 30000),
        'events_per_minute': 5,
    },
    'casual_browser': {
        'event_types': ['view', 'skip', 'view', 'click', 'skip', 'skip'],
        'dwell_time_range': (1000, 15000),
        'events_per_minute': 3,
    },
}

# --- Pre-defined users (so the dashboard always has test users) ---
FIXED_USER_IDS = [
    "user_001", "user_002", "user_003", "user_004", "user_005",
    "user_006", "user_007", "user_008", "user_009", "user_010",
]

# --- Content categories and creators ---
CATEGORIES = ['sci-fi', 'drama', 'comedy', 'news', 'sports', 'documentary', 'music', 'tech']
CREATORS = [f"creator_{i:03d}" for i in range(1, 21)]

# --- Generate fixed content IDs ---
FIXED_CONTENT_IDS = [f"content_{i:03d}" for i in range(1, 51)]


def create_producer():
    """Create Kafka producer with retries."""
    for attempt in range(30):
        try:
            producer = KafkaProducer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                key_serializer=lambda k: k.encode('utf-8') if k else None,
                acks='all',
                retries=5,
            )
            logger.info("✅ Connected to Kafka successfully!")
            return producer
        except Exception as e:
            logger.warning(f"⏳ Attempt {attempt+1}/30 - Kafka not ready: {e}")
            time.sleep(5)
    raise RuntimeError("Could not connect to Kafka after 30 attempts")


def publish_content_metadata(producer):
    """Publish initial content metadata to the compacted topic."""
    logger.info("📚 Publishing content metadata...")
    for content_id in FIXED_CONTENT_IDS:
        metadata = {
            "content_id": content_id,
            "category": random.choice(CATEGORIES),
            "creator_id": random.choice(CREATORS),
            "publish_timestamp": datetime.now(timezone.utc).isoformat()
        }
        producer.send(
            CONTENT_METADATA_TOPIC,
            key=content_id,
            value=metadata
        )
    producer.flush()
    logger.info(f"✅ Published metadata for {len(FIXED_CONTENT_IDS)} content items")


def get_event_timestamp(sim_time: datetime, is_late: bool) -> str:
    """Get timestamp for an event. Late events get backdated."""
    if is_late:
        # Late event: between 35 and 90 seconds in the past
        delay_seconds = random.uniform(35, 90)
        event_time = sim_time - timedelta(seconds=delay_seconds)
        logger.debug(f"🕐 Late event: {delay_seconds:.1f}s behind sim_time")
    else:
        # Small jitter of up to 5 seconds (normal network delay)
        jitter = random.uniform(0, 5)
        event_time = sim_time - timedelta(seconds=jitter)
    return event_time.replace(tzinfo=timezone.utc).isoformat()


def generate_user_event(user_id: str, archetype: str, sim_time: datetime) -> dict:
    """Generate a single user event."""
    profile = USER_ARCHETYPES[archetype]
    is_late = random.random() < LATE_EVENT_PCT

    return {
        "user_id": user_id,
        "content_id": random.choice(FIXED_CONTENT_IDS),
        "event_type": random.choice(profile['event_types']),
        "dwell_time_ms": random.randint(*profile['dwell_time_range']),
        "timestamp": get_event_timestamp(sim_time, is_late)
    }


def main():
    logger.info("🚀 Starting Kafka Producer...")
    logger.info(f"  Kafka: {KAFKA_BOOTSTRAP_SERVERS}")
    logger.info(f"  Late event rate: {LATE_EVENT_PCT*100:.1f}%")
    logger.info(f"  Simulation speed: {SIMULATION_SPEED_FACTOR}x")

    producer = create_producer()

    # Publish content metadata first
    publish_content_metadata(producer)

    # Assign archetypes to fixed users
    user_archetypes = {}
    archetype_names = list(USER_ARCHETYPES.keys())
    for i, uid in enumerate(FIXED_USER_IDS):
        user_archetypes[uid] = archetype_names[i % len(archetype_names)]

    # Also create some random users
    random_users = [fake.uuid4()[:8] for _ in range(10)]
    for uid in random_users:
        user_archetypes[uid] = random.choice(archetype_names)

    all_users = FIXED_USER_IDS + random_users

    # Mark producer as running (for healthcheck)
    open('/tmp/producer_running', 'w').close()

    logger.info(f"👥 Simulating {len(all_users)} users")
    logger.info("📡 Starting event production loop...")

    event_count = 0
    late_event_count = 0
    sim_time = datetime.now(timezone.utc)

    while True:
        loop_start = time.time()

        # Advance simulated time
        real_elapsed = time.time() - loop_start
        sim_time = datetime.now(timezone.utc)

        # Generate events for a batch of users
        users_this_round = random.sample(all_users, min(len(all_users), 5))

        for user_id in users_this_round:
            archetype = user_archetypes[user_id]
            profile = USER_ARCHETYPES[archetype]

            # Number of events based on archetype speed
            num_events = max(1, int(profile['events_per_minute'] / 10))

            for _ in range(num_events):
                event = generate_user_event(user_id, archetype, sim_time)

                # Check if this is a late event
                event_ts = datetime.fromisoformat(event['timestamp'].replace('Z', '+00:00'))
                delay = (sim_time - event_ts).total_seconds()
                if delay > 30:
                    late_event_count += 1

                producer.send(
                    USER_EVENTS_TOPIC,
                    key=user_id,
                    value=event
                )
                event_count += 1

        producer.flush()

        if event_count % 100 == 0 and event_count > 0:
            late_pct = (late_event_count / event_count * 100) if event_count > 0 else 0
            logger.info(
                f"📊 Events: {event_count} | Late: {late_event_count} ({late_pct:.1f}%) | "
                f"Sim time: {sim_time.strftime('%H:%M:%S')}"
            )

        # Sleep to control rate (produce ~10 events per second real time)
        time.sleep(0.5)


if __name__ == '__main__':
    main()