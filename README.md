# Real-Time Feature Engineering Pipeline

A production-style real-time feature engineering pipeline built with Apache Kafka and Apache Flink. This system captures live user interaction data, computes machine learning features in real time, and serves them through a live observability dashboard.

---

## What This Project Does

Modern machine learning models need fresh data. This pipeline simulates the core infrastructure used by companies like Netflix, YouTube, and Amazon to compute real-time features for recommendation systems.

**Example:** If a user just watched three sci-fi trailers, the system knows this within seconds and can immediately update their feature profile — rather than waiting for a nightly batch job.

---

## Architecture

```
User Interactions  →  Kafka (user-events)  →  Feature Engineering Job
                                                        ↓
Content Metadata   →  Kafka (content-metadata)   Feature Store (Kafka)
                                                        ↓
                                              Observability Dashboard
```

**Components:**

- **Producer** — Simulates user activity (views, clicks, likes, shares). Sends ~5% of events with deliberately late timestamps to test watermark behavior
- **Apache Kafka** — Central message bus with three topics: user-events, content-metadata, and feature-store
- **Feature Engineering Job** — Reads user events, computes windowed features, writes results to feature-store
- **Dashboard** — Flask web app showing live feature values, freshness metrics, and pipeline health

---

## Features Computed

| Feature | Type | Window |
|---|---|---|
| `click_rate` | Per-user | 1-hour tumbling window |
| `avg_dwell_time` | Per-user | 1-hour tumbling window |
| `event_count_1h` | Per-user | 1-hour tumbling window |
| `engagement_rate` | Per-content | 15-min sliding window, 5-min slide |
| `view_velocity` | Per-content | 15-min sliding window, 5-min slide |
| `category_affinity_score` | Per-user per category | Stream-table join + 1-hour tumbling window |

---

## Tech Stack

| Technology | Version | Purpose |
|---|---|---|
| Apache Kafka | 7.4.0 (Confluent) | Event bus and feature store backend |
| Apache Flink | 1.17.1 | Stream processing framework |
| Python | 3.10 | Producer, feature job, dashboard |
| Flask + SocketIO | 3.0.0 | Real-time dashboard backend |
| Docker + Compose | Latest | Containerization and orchestration |

---

## Project Structure

```
realtime-feature-pipeline/
│
├── docker-compose.yml          # Orchestrates all services
├── .env.example                # Environment variable template
├── submission.json             # Test entity IDs for evaluation
├── ANALYSIS.md                 # Batch vs streaming analysis report
├── README.md                   # This file
│
├── producer/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── producer.py             # Simulates user activity, sends to Kafka
│
├── flink-job/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── feature_job.py          # Feature engineering pipeline
│
└── dashboard/
    ├── Dockerfile
    ├── requirements.txt
    ├── app.py                  # Flask + SocketIO backend
    └── templates/
        └── index.html          # Real-time dashboard UI
```

---

## Prerequisites

- [Docker Desktop](https://www.docker.com/products/docker-desktop/) (version 20+)
- At least **4GB RAM** allocated to Docker
- Ports **8050**, **8081**, **9092**, **2181** must be free

---

## Quick Start

**1. Clone the repository**
```bash
git clone https://github.com/23MH1A05M1/-Real-Time-ML-Feature-Engineering-Pipeline-with-Kafka-and-Apache-Flink
cd realtime-feature-pipeline
```

**2. Start all services**
```bash
docker-compose up --build -d
```

**3. Wait about 3 minutes for everything to start, then check status**
```bash
docker-compose ps
```

All services should show as `healthy`.

**4. Open the dashboard**

Go to [http://localhost:8050](http://localhost:8050) in your browser.

**5. Open the Flink Web UI**

Go to [http://localhost:8081](http://localhost:8081) to see the Flink cluster.

---

## Verifying the Pipeline

**Check all Kafka topics were created:**
```bash
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --list
```

Expected output:
```
content-metadata
feature-store
flink-metrics
user-events
```

**Check topic configuration (compact policy):**
```bash
docker exec kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic feature-store
```

**Watch live user events:**
```bash
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic user-events --max-messages 5 --from-beginning
```

**Watch live computed features:**
```bash
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic feature-store --max-messages 5 --from-beginning
```

**Check producer logs:**
```bash
docker-compose logs --tail=20 producer
```

**Check feature job logs:**
```bash
docker-compose logs --tail=20 flink-job-submitter
```

---

## Using the Dashboard

1. Open [http://localhost:8050](http://localhost:8050)
2. Wait 1-2 minutes for initial features to be computed
3. In the **Entity Feature Viewer**, type `user_001` and click Search
4. You will see all computed features for that user with freshness timestamps
5. The **Live Feature Updates** feed shows features being written in real time
6. The **Feature Freshness Monitor** shows how recently each feature type was updated

---

## Kafka Topics

| Topic | Partitions | Cleanup Policy | Purpose |
|---|---|---|---|
| `user-events` | 3 | delete | Raw user interaction stream |
| `content-metadata` | 3 | compact | Content lookup table (KTable) |
| `feature-store` | 3 | compact | Computed ML features (latest per key) |
| `flink-metrics` | 1 | delete | Pipeline health metrics |

---

## Data Schemas

**user-events**
```json
{
  "user_id": "user_001",
  "content_id": "content_023",
  "event_type": "view",
  "dwell_time_ms": 45000,
  "timestamp": "2024-01-15T10:30:00+00:00"
}
```

**content-metadata** (key = content_id)
```json
{
  "content_id": "content_023",
  "category": "sci-fi",
  "creator_id": "creator_007",
  "publish_timestamp": "2024-01-10T08:00:00+00:00"
}
```

**feature-store** (key = entity_id:feature_name)
```json
{
  "entity_id": "user_001",
  "feature_name": "click_rate",
  "feature_value": 0.1250,
  "computed_at": "2024-01-15T11:00:00+00:00"
}
```

---

## Event Time and Watermarks

The pipeline uses **event-time processing** — events are processed based on the timestamp embedded in the event data, not when they arrive at the processor.

**Watermark Strategy:** `BoundedOutOfOrderness(30 seconds)`

This means the pipeline waits 30 seconds past the latest observed event time before closing a window. Events arriving more than 30 seconds late are dropped and counted in the **Late Events Dropped** metric on the dashboard.

**Late Event Simulation:** The producer deliberately sends 5% of events with timestamps 35–90 seconds in the past to test this behavior.

---

## User Archetypes

The producer simulates four types of users:

| Archetype | Behavior | Events/Minute |
|---|---|---|
| `binge_watcher` | Long views, many likes | 8 |
| `news_scanner` | Short views, frequent clicks | 20 |
| `social_sharer` | Moderate views, many shares | 5 |
| `casual_browser` | Short views, many skips | 3 |

---

## Stopping the Pipeline

```bash
# Stop all services
docker-compose down

# Stop and delete all data volumes (clean reset)
docker-compose down -v
```

---

## Troubleshooting

**Services not starting / unhealthy**
```bash
# Check logs for a specific service
docker-compose logs <service-name>

# Increase Docker memory to at least 4GB in Docker Desktop Settings > Resources
```

**No features appearing on dashboard**
```bash
# Check if feature job is running
docker-compose logs flink-job-submitter

# Check if feature-store has data
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic feature-store --max-messages 3 --from-beginning
```

**Port already in use**
```bash
# Find what is using the port (Windows PowerShell)
netstat -ano | findstr :8050

# Then stop that process or change the port in docker-compose.yml
```

**Full clean restart**
```bash
docker-compose down -v
docker system prune -f
docker-compose up --build -d
```

---

## Test Entities

From `submission.json`:

| Field | Value |
|---|---|
| `test_user_id` | `user_001` |
| `test_content_id` | `content_001` |

These IDs are continuously generated by the producer and will always have feature data available.

---

## Analysis

See [ANALYSIS.md](./ANALYSIS.md) for a detailed comparison of batch vs streaming feature computation and an explanation of how the watermarking strategy handles late events.
