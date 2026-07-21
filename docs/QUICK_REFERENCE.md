# SmartDQ Kafka - Quick Reference Card

## 🚀 Start Here (60 seconds)

```bash
# 1. Start Kafka
docker-compose up -d

# 2. Test setup
python demo_kafka.py

# 3. Run app
streamlit run stream_app.py

# 4. Open browser
# http://localhost:8501
```

---

## 📋 Common Commands

### Setup & Verification
```bash
# Start Kafka broker
docker-compose up -d

# Stop Kafka
docker-compose down

# View logs
docker-compose logs kafka

# Check status
docker-compose ps
```

### Testing
```bash
# Run full test suite
python demo_kafka.py

# Generate sample data
python -c "from services.ingest.kafka_setup import KafkaSetupManager; KafkaSetupManager.generate_sample_data(num_records=1000)"
```

### Running Apps
```bash
# Dashboard
streamlit run stream_app.py

# Batch processing
streamlit run main_app.py
```

### Monitoring
```bash
# Kafka UI
# http://localhost:8080

# Consumer lag
python -c "from services.ingest.kafka_stream_consumer import KafkaStreamConsumer; print(KafkaStreamConsumer().get_consumer_lag())"

# List topics
python -c "from services.ingest.kafka_setup import KafkaSetupManager; print(KafkaSetupManager.list_topics())"
```

---

## 🐍 Python API Cheat Sheet

### Producer - Send Data
```python
from services.ingest.kafka_producer import KafkaDataProducer

producer = KafkaDataProducer(topic="smartdq_stream")

# Send single record
producer.send_record({'id': 1, 'value': 100})

# Send batch
records = [{'id': i, 'value': i*10} for i in range(100)]
sent = producer.send_batch(records, key_field='id')

producer.close()
```

### Consumer - Get Data
```python
from services.ingest.kafka_stream_consumer import KafkaStreamConsumer

consumer = KafkaStreamConsumer(
    topic="smartdq_stream",
    batch_size=100,
    batch_timeout_seconds=10
)

# Get single batch
df = consumer.consume_batch()

# Continuous stream
for df_batch in consumer.stream_batches():
    print(f"Got batch of {len(df_batch)} records")
    if len(df_batch) > 100:
        break

consumer.close()
```

### Processor - Analyze Quality
```python
from services.dq_engine.realtime_processor import RealtimeDQProcessor

processor = RealtimeDQProcessor(window_size=1000)

# Process batch
metrics = processor.process_batch(df)

# Get aggregated metrics
agg = processor.get_aggregated_metrics()
print(f"Records processed: {agg['total_records_processed']}")

# Get recent metrics
recent = processor.get_recent_metrics(limit=10)
```

### Setup & Management
```python
from services.ingest.kafka_setup import KafkaSetupManager

# Check if running
if KafkaSetupManager.check_kafka_available():
    print("Kafka is ready!")

# Create topic
KafkaSetupManager.create_topic("my_topic", partitions=3)

# List topics
topics = KafkaSetupManager.list_topics()

# Get topic info
info = KafkaSetupManager.get_topic_info("smartdq_stream")

# Generate sample data
KafkaSetupManager.generate_sample_data(num_records=500)
```

---

## 📊 Configuration Quick Reference

### Consumer Settings
| Setting | Default | Typical Range |
|---------|---------|---------------|
| batch_size | 50 | 10-500 |
| batch_timeout_seconds | 10 | 1-30 |
| group_id | smartdq_consumer_group | - |

### Processor Settings
| Setting | Default | Typical Range |
|---------|---------|---------------|
| window_size | 1000 | 100-5000 |
| retention_hours | 24 | 1-168 |

### Streamlit Settings
(Configure in sidebar)
| Setting | Default |
|---------|---------|
| Kafka Host | localhost |
| Kafka Port | 9092 |
| Topic | smartdq_stream |
| Batch Size | 50 |
| Timeout | 10 |

---

## 🎯 Quality Metrics at a Glance

| Metric | What it Measures | Example |
|--------|-----------------|---------|
| **Completeness** | Missing values per column | 95% complete |
| **Validity** | Schema compliance | Type mismatches: 0 |
| **Timeliness** | Message latency | Avg 245ms |
| **Anomalies** | Statistical outliers | 2 detected (Z>3σ) |
| **Duplicates** | Exact record duplicates | 3 found (3%) |
| **Schema** | Structure validation | Compliant ✓ |

---

## 🔍 Troubleshooting Quick Fixes

### Connection Refused
```bash
docker-compose restart kafka
```

### No Data in Dashboard
```python
from services.ingest.kafka_setup import KafkaSetupManager
KafkaSetupManager.generate_sample_data(500)
```

### Consumer Lag Growing
```python
# Increase batch size
consumer = KafkaStreamConsumer(batch_size=200)
```

### High Memory Usage
```python
# Reduce window size
processor = RealtimeDQProcessor(window_size=100)
```

### Can't Find Topic
```python
from services.ingest.kafka_setup import KafkaSetupManager
KafkaSetupManager.list_topics()  # See available topics
```

---

## 📁 File Directory

| File | Purpose |
|------|---------|
| `stream_app.py` | Real-time dashboard |
| `demo_kafka.py` | Test suite |
| `docker-compose.yml` | Kafka setup |
| `kafka_producer.py` | Send data |
| `kafka_stream_consumer.py` | Receive data |
| `kafka_setup.py` | Manage topics |
| `realtime_processor.py` | Analyze quality |

---

## 📚 Documentation Map

- **5-min overview**: `KAFKA_QUICKSTART.md`
- **Full API docs**: `KAFKA_INTEGRATION.md`
- **Architecture**: `ARCHITECTURE.md`
- **Problem solving**: `TROUBLESHOOTING.md`
- **This card**: You are here! 📍

---

## ⚡ Performance Tips

### For High Throughput
```python
consumer = KafkaStreamConsumer(
    batch_size=500,           # Larger batches
    batch_timeout_seconds=2   # Short timeout
)
```

### For Low Latency
```python
consumer = KafkaStreamConsumer(
    batch_size=20,            # Smaller batches
    batch_timeout_seconds=1   # Quick flush
)
```

### For Limited Memory
```python
processor = RealtimeDQProcessor(
    window_size=100,          # Small buffer
    retention_hours=1         # Less history
)
```

---

## 🔗 Important URLs

| URL | Purpose |
|-----|---------|
| `http://localhost:8501` | Streamlit Dashboard |
| `http://localhost:8080` | Kafka UI |
| `http://localhost:2181` | Zookeeper |
| `localhost:9092` | Kafka Broker |

---

## 💡 Pro Tips

1. **Always test first**: Run `python demo_kafka.py`
2. **Monitor lag**: Use `get_consumer_lag()` to detect issues
3. **Generate test data**: Use `generate_sample_data()` during setup
4. **Check logs**: `docker-compose logs kafka` for debug info
5. **Use consumer groups**: For scaling horizontally
6. **Adjust batch size**: Based on your latency requirements
7. **Monitor memory**: Reduce window_size if memory grows
8. **Reset offsets**: Use `seek_to_latest()` for fresh start

---

## 🚦 Status Indicators

| Status | Meaning | Action |
|--------|---------|--------|
| ● LIVE | Stream active | Monitor metrics |
| ⏸ PAUSED | Stream stopped | Click Start Stream |
| ⚠ ERROR | Connection failed | Check Kafka status |
| 📊 METRICS | Data received | Analysis in progress |

---

## 📞 When Things Go Wrong

### Connection fails?
```bash
docker-compose logs kafka | tail -20
```

### No data?
```bash
docker-compose logs zookeeper | tail -20
python demo_kafka.py
```

### Slow processing?
```python
import time
start = time.time()
metrics = processor.process_batch(df)
print(f"Time: {time.time()-start}s")
```

### Memory leak?
```python
# Check buffer
processor.metrics_history.__len__()  # Should stay ~100
processor.record_buffer.__len__()    # Should stay ~1000
```

---

## ✅ Deployment Checklist

- [ ] Install `kafka-python`: `pip install kafka-python`
- [ ] Start Kafka: `docker-compose up -d`
- [ ] Test setup: `python demo_kafka.py`
- [ ] Generate data: `python demo_kafka.py`
- [ ] Launch app: `streamlit run stream_app.py`
- [ ] Configure in sidebar
- [ ] Click "Start Stream"
- [ ] Monitor metrics
- [ ] Set up alerts (optional)

---

## 🎓 Learning Path

1. **Read**: `KAFKA_QUICKSTART.md` (5 min)
2. **Test**: `python demo_kafka.py` (2 min)
3. **Explore**: Dashboard UI (5 min)
4. **Learn**: `KAFKA_INTEGRATION.md` (15 min)
5. **Implement**: Your data sources (varies)
6. **Scale**: `ARCHITECTURE.md` patterns (ongoing)

---

## 🆘 Emergency Commands

```bash
# Nuclear option - reset everything
docker-compose down -v

# Wait and restart
sleep 5
docker-compose up -d

# Verify
python demo_kafka.py
```

---

## 📝 Common Data Formats

### JSON to Kafka
```python
import json
record = {'id': 1, 'amount': 100.50}
producer.send_record(record)
```

### CSV Row to Kafka
```python
record = dict(df_row)
producer.send_record(record)
```

### Database Record to Kafka
```python
record = {
    'id': row['id'],
    'name': row['name'],
    'timestamp': row['created_at'].isoformat()
}
producer.send_record(record)
```

---

## 🎊 You're Ready!

You have everything needed to:
- ✅ Send real-time data to Kafka
- ✅ Analyze data quality live
- ✅ Monitor metrics in dashboard
- ✅ Detect anomalies automatically
- ✅ Scale to high throughput

**Next step**: `docker-compose up -d` 🚀

---

*Quick Reference v1.0 - Updated Feb 8, 2026*
