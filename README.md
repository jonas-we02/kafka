# Real-time News Aggregator with Kafka

A real-time news aggregator using Apache Kafka, polling RSS feeds from Tagesschau, Spiegel, and Heise.

## Quick Start

### Start the services
```bash
docker-compose up -d
```

### Stop the services
```bash
docker-compose down
```

### Stop and clear all data (reset everything)
```bash
docker-compose down -v
docker-compose up -d
```

## Access

- **Dashboard**: http://localhost:8501
- **Kafka**: localhost:9092

## Useful Commands

### View logs
```bash
# All services
docker-compose logs -f

# Specific service
docker-compose logs -f producer
docker-compose logs -f dashboard
docker-compose logs -f kafka
```

### Restart a service
```bash
docker-compose restart producer
docker-compose restart dashboard
```

### Reset Kafka messages

**Option 1: Reset consumer group offsets (recommended if dashboard not showing messages)**
```bash
# Reset to read from beginning
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 --group news-dashboard --reset-offsets --to-earliest --topic news_feed --execute

# Or reset to latest (only new messages)
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 --group news-dashboard --reset-offsets --to-latest --topic news_feed --execute
```

**Option 2: Delete topic (will be recreated automatically)**
```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --delete --topic news_feed
```

**Option 3: Clear all data (nuclear option)**
```bash
docker-compose down -v
docker-compose up -d
```

### Debugging - Check if messages are being produced/consumed

**Check if topic exists and has messages:**
```bash
# List topics
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list

# Check topic details
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --describe --topic news_feed

# View messages in topic (from beginning)
docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic news_feed --from-beginning --max-messages 5

# Check consumer group status
docker exec -it kafka kafka-consumer-groups --bootstrap-server localhost:9092 --group news-dashboard --describe
```

### Check Kafka topics
```bash
docker exec -it kafka kafka-topics --bootstrap-server localhost:9092 --list
```

### View messages in topic
```bash
docker exec -it kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic news_feed --from-beginning
```

## Project Structure

```
kafka/
├── producer/          # RSS feed poller and Kafka producer
├── dashboard/         # Streamlit dashboard
├── docker-compose.yml
└── .dockerignore
```

## How It Works

1. **Producer**: Polls RSS feeds every 60 seconds and sends news to Kafka topic `news_feed`
2. **Kafka**: Stores messages in partitions
3. **Dashboard**: Consumes messages from Kafka and displays them in real-time

## Configuration

- **Producer polling interval**: 60 seconds (change in `producer/producer.py`)
- **Dashboard refresh interval**: 3 seconds (adjustable in UI)
- **Kafka topic**: `news_feed`
- **Consumer group**: `news-dashboard`

