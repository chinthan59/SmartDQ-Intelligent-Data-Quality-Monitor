# SmartDQ Kafka Quick Start Guide

## 5-Minute Setup

### Step 1: Start Kafka (choose one method)

#### Option A: Using Docker Compose (Recommended)
```bash
docker-compose up -d
```

This starts:
- Kafka broker on `localhost:9092`
- Zookeeper on `localhost:2181`
- Kafka UI (optional) on `http://localhost:8080`

Wait 10 seconds for Kafka to be ready.

#### Option B: Using Docker
```bash
docker run -d -p 9092:9092 confluentinc/cp-kafka:7.5.0 \
  -e KAFKA_ADVERTISED_LISTENERS=PLAINTEXT://localhost:9092 \
  -e KAFKA_ZOOKEEPER_CONNECT=zookeeper:2181
```

#### Option C: Using Confluent Cloud or External Kafka
Update `bootstrap_servers` in the app configuration.

---

### Step 2: Test Kafka Setup

```bash
python demo_kafka.py
```

This script will:
✓ Test Kafka connection
✓ Create necessary topics
✓ Send test data
✓ Consume data
✓ Display metrics

---

### Step 3: Run the Streamlit App

```bash
streamlit run stream_app.py
```

---

### Step 4: Configure and Start Streaming

1. Open Streamlit in your browser (default: `http://localhost:8501`)
2. In the sidebar, configure:
   - **Kafka Host**: `localhost`
   - **Kafka Port**: `9092`
   - **Topic Name**: `smartdq_stream`
   - **Batch Size**: `50` (adjust as needed)
   - **Timeout**: `10` seconds

3. Click **▶️ Start Stream**

4. Monitor real-time data quality metrics!

---

## Data Flow

```
Producer → Kafka Topic → Consumer → DQ Processor → Streamlit UI
   ↓          ↓            ↓            ↓             ↓
Send    Batch   Consume   Analyze   Display
Records   50    Batches  Quality   Live
         records          Metrics   Dashboard
```

---

## Example: Send Custom Data

```python
from services.ingest.kafka_producer import KafkaDataProducer

producer = KafkaDataProducer(
    bootstrap_servers="localhost:9092",
    topic="smartdq_stream"
)

# Send your data
records = [
    {'id': 1, 'amount': 100, 'status': 'active'},
    {'id': 2, 'amount': 200, 'status': 'active'},
    {'id': 3, 'amount': None, 'status': 'inactive'},  # Missing value
]

sent = producer.send_batch(records, key_field='id')
print(f"Sent {sent} records")

producer.close()
```

---

## Monitor Kafka

### Check Topics
```bash
# List all topics
python -c "from services.ingest.kafka_setup import KafkaSetupManager; print(KafkaSetupManager.list_topics())"

# Get topic info
python -c "from services.ingest.kafka_setup import KafkaSetupManager; import json; print(json.dumps(KafkaSetupManager.get_topic_info('smartdq_stream'), indent=2))"
```

### Using Kafka UI
If using docker-compose, visit: `http://localhost:8080`

---

## Common Issues & Solutions

### ❌ "Kafka broker not available"
**Solution**: Ensure Kafka is running
```bash
docker-compose ps
# or
docker ps | grep kafka
```

### ❌ "Topic does not exist"
**Solution**: Run demo to create topics
```bash
python demo_kafka.py
```

### ❌ "Connection timeout"
**Solution**: Check firewall and Kafka logs
```bash
docker-compose logs kafka
```

### ❌ "No data appearing"
**Solution**: Generate sample data first
```python
from services.ingest.kafka_setup import KafkaSetupManager
KafkaSetupManager.generate_sample_data(num_records=500)
```

---

## Performance Tips

| Scenario | Batch Size | Timeout | Window |
|----------|-----------|---------|--------|
| **High throughput** | 500 | 5s | 500 |
| **Balanced** | 100 | 10s | 1000 |
| **Low latency** | 20 | 2s | 100 |
| **Memory constrained** | 50 | 10s | 200 |

---

## Next Steps

1. **Customize Data**: Adapt `demo_kafka.py` for your data format
2. **Set Alerts**: Modify `stream_app.py` to trigger alerts on quality issues
3. **Archive Data**: Store processed data in S3/Azure/GCS
4. **Dashboard**: Add custom visualizations in Streamlit
5. **Scaling**: Add more Kafka partitions and consumer groups

---

## File Structure

```
SmartDQ/
├── stream_app.py                 # Main streaming UI
├── demo_kafka.py                 # Demo & testing script
├── docker-compose.yml            # Kafka setup
├── KAFKA_INTEGRATION.md          # Full documentation
├── services/
│   ├── ingest/
│   │   ├── kafka_producer.py      # Send data to Kafka
│   │   ├── kafka_stream_consumer.py # Consume from Kafka
│   │   └── kafka_setup.py          # Kafka management
│   └── dq_engine/
│       └── realtime_processor.py   # DQ analysis engine
```

---

## Support

For issues or questions:
1. Check logs: `docker-compose logs kafka`
2. Review documentation: `KAFKA_INTEGRATION.md`
3. Run demo: `python demo_kafka.py`

Happy streaming! 🚀
