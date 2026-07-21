# Kafka Integration for SmartDQ

This guide explains how to set up and use Kafka for real-time data quality monitoring in SmartDQ.

## Quick Start

### 1. Install Dependencies

```bash
pip install -r requirements.txt
```

This includes `kafka-python` for Kafka integration.

### 2. Start Kafka Broker

#### Using Docker (Recommended):

```bash
docker run -d \
  -p 9092:9092 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181 \
  confluentinc/cp-kafka:latest
```

#### Using Docker Compose:

Create `docker-compose.yml`:

```yaml
version: '3.8'

services:
  zookeeper:
    image: confluentinc/cp-zookeeper:latest
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181

  kafka:
    image: confluentinc/cp-kafka:latest
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:29092,PLAINTEXT_HOST://localhost:9092
      KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT
      KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
```

Run with:
```bash
docker-compose up -d
```

### 3. Create Kafka Topic

```python
from services.ingest.kafka_setup import KafkaSetupManager

# Create topic with 3 partitions
KafkaSetupManager.create_topic(
    topic_name="smartdq_stream",
    bootstrap_servers="localhost:9092",
    partitions=3,
    replication_factor=1
)
```

### 4. Generate Sample Data (Optional)

```python
from services.ingest.kafka_setup import KafkaSetupManager

# Generate 1000 sample records
KafkaSetupManager.generate_sample_data(
    num_records=1000,
    topic="smartdq_stream",
    bootstrap_servers="localhost:9092"
)
```

### 5. Run the Real-Time Stream App

```bash
streamlit run stream_app.py
```

Then configure in the sidebar and click "Start Stream".

## Architecture

### Components

#### 1. **KafkaStreamConsumer** (`services/ingest/kafka_stream_consumer.py`)
- Consumes streaming data from Kafka topics
- Batches records for efficient processing
- Supports continuous streaming and batch retrieval
- Tracks consumer lag and offsets

#### 2. **KafkaDataProducer** (`services/ingest/kafka_producer.py`)
- Sends data to Kafka topics
- Supports single record and batch operations
- Configurable acknowledgments and retries

#### 3. **RealtimeDQProcessor** (`services/dq_engine/realtime_processor.py`)
- Real-time data quality analysis
- Detects anomalies, duplicates, and schema issues
- Calculates completeness and validity metrics
- Maintains metrics history

#### 4. **KafkaSetupManager** (`services/ingest/kafka_setup.py`)
- Topic management (create, delete, list)
- Broker health checks
- Sample data generation

## Usage Examples

### Basic Stream Consumption

```python
from services.ingest.kafka_stream_consumer import KafkaStreamConsumer
from services.dq_engine.realtime_processor import RealtimeDQProcessor

# Initialize consumer and processor
consumer = KafkaStreamConsumer(
    topic="smartdq_stream",
    bootstrap_servers="localhost:9092",
    batch_size=100
)
processor = RealtimeDQProcessor(window_size=1000)

# Process streams
for df_batch in consumer.stream_batches():
    metrics = processor.process_batch(df_batch)
    print(f"Processed {len(df_batch)} records")
    print(f"Anomalies detected: {len(metrics['anomalies'])}")
```

### Sending Data to Kafka

```python
from services.ingest.kafka_producer import KafkaDataProducer

producer = KafkaDataProducer(
    bootstrap_servers="localhost:9092",
    topic="smartdq_stream"
)

# Send single record
record = {
    'id': 1,
    'value': 100,
    'category': 'A',
    'timestamp': '2024-01-01T10:00:00'
}
producer.send_record(record, key='id_1')

# Send batch
records = [...]
sent = producer.send_batch(records, key_field='id')

producer.close()
```

### Real-Time Quality Metrics

```python
processor = RealtimeDQProcessor()

# Get aggregated metrics
agg_metrics = processor.get_aggregated_metrics()
print(f"Total records processed: {agg_metrics['total_records_processed']}")
print(f"Batches processed: {agg_metrics['batches_processed']}")
print(f"Anomalies detected: {agg_metrics['total_anomalies_detected']}")

# Get recent batch metrics
recent = processor.get_recent_metrics(limit=5)
```

## Configuration

### Kafka Consumer Settings

| Setting | Default | Description |
|---------|---------|-------------|
| `topic` | `smartdq_stream` | Kafka topic name |
| `bootstrap_servers` | `localhost:9092` | Broker address |
| `group_id` | `smartdq_consumer_group` | Consumer group ID |
| `batch_size` | `50` | Records per batch |
| `batch_timeout_seconds` | `10` | Max wait time |

### Real-Time Processor Settings

| Setting | Default | Description |
|---------|---------|-------------|
| `window_size` | `1000` | Max records in memory |
| `retention_hours` | `24` | Metrics retention period |

## Metrics Explained

### Completeness
- Missing value count and percentage per column
- Valid record count

### Validity
- Schema compliance checking
- Data type mismatch detection
- Invalid records tracking

### Timeliness
- Message timestamp tracking
- Average latency calculation
- Staleness detection

### Anomalies
- Z-score based detection (>3 std devs)
- Numeric column analysis
- Anomaly percentage per column

### Duplicates
- Exact duplicate record detection
- Duplicate percentage

### Schema Compliance
- Column presence validation
- Data type verification
- Issue documentation

## Performance Tuning

### For High Throughput
```python
consumer = KafkaStreamConsumer(
    batch_size=500,  # Increase batch size
    batch_timeout_seconds=5  # Reduce wait time
)
```

### For Low Latency
```python
consumer = KafkaStreamConsumer(
    batch_size=10,  # Small batches
    batch_timeout_seconds=1  # Quick flush
)
```

### For Memory Efficiency
```python
processor = RealtimeDQProcessor(
    window_size=100,  # Smaller buffer
    retention_hours=1  # Less history
)
```

## Troubleshooting

### Connection Issues
```python
from services.ingest.kafka_setup import KafkaSetupManager

# Check if Kafka is available
if KafkaSetupManager.check_kafka_available():
    print("Kafka is running")
else:
    print("Kafka connection failed")
```

### Topic Issues
```python
# List available topics
topics = KafkaSetupManager.list_topics()
print(f"Available topics: {topics}")

# Get topic info
info = KafkaSetupManager.get_topic_info("smartdq_stream")
print(f"Topic info: {info}")
```

### Consumer Lag
```python
consumer = KafkaStreamConsumer(topic="smartdq_stream")
lag = consumer.get_consumer_lag()
print(f"Consumer lag: {lag}")
```

## Next Steps

1. **Set up monitoring dashboard** for real-time alerts
2. **Implement data remediation** based on detected issues
3. **Add ML models** for predictive quality scoring
4. **Create webhooks** for external system integration
5. **Build data lineage** tracking for streaming pipelines

## API Reference

### KafkaStreamConsumer
- `consume_batch(timeout_ms)` - Consume one batch
- `stream_batches()` - Continuous stream generator
- `seek_to_earliest()` - Reset to start
- `seek_to_latest()` - Reset to end
- `get_consumer_lag()` - Get partition lag
- `close()` - Close consumer

### KafkaDataProducer
- `send_record(data, key)` - Send single record
- `send_batch(records, key_field)` - Send multiple records
- `close()` - Close producer

### RealtimeDQProcessor
- `process_batch(df)` - Process DataFrame
- `get_aggregated_metrics()` - Overall metrics
- `get_recent_metrics(limit)` - Recent batch metrics

### KafkaSetupManager
- `check_kafka_available()` - Test broker connection
- `create_topic()` - Create new topic
- `list_topics()` - List all topics
- `delete_topic()` - Delete topic
- `get_topic_info()` - Get topic details
- `generate_sample_data()` - Create test data

## License

Same as SmartDQ project.
