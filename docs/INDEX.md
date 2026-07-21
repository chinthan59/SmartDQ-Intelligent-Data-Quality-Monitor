# SmartDQ Kafka Integration - Master Index

## 🎯 Start Here

### First Time Setup (Choose Your Path)

#### ⚡ **The Express Lane** (5 minutes)
1. Read: [`QUICK_REFERENCE.md`](QUICK_REFERENCE.md) (This page!)
2. Run: `docker-compose up -d` 
3. Test: `python demo_kafka.py`
4. Launch: `streamlit run stream_app.py`
5. Monitor: http://localhost:8501

#### 📚 **The Learning Path** (30 minutes)
1. Read: [`KAFKA_QUICKSTART.md`](KAFKA_QUICKSTART.md) - Concepts & setup
2. Explore: [`ARCHITECTURE.md`](ARCHITECTURE.md) - How it works
3. Try: `python demo_kafka.py` - See it in action
4. Study: [`KAFKA_INTEGRATION.md`](KAFKA_INTEGRATION.md) - Deep dive

#### 🔧 **The Professional Path** (1-2 hours)
1. Read: [`COMPLETION_REPORT.md`](COMPLETION_REPORT.md) - Project overview
2. Study: [`ARCHITECTURE.md`](ARCHITECTURE.md) - System design
3. Reference: [`KAFKA_INTEGRATION.md`](KAFKA_INTEGRATION.md) - Complete API
4. Practice: Use examples in this index
5. Master: [`TROUBLESHOOTING.md`](TROUBLESHOOTING.md) - Advanced scenarios

---

## 📚 Documentation Index

### Essential Reading

| Document | Audience | Time | Purpose |
|----------|----------|------|---------|
| [`QUICK_REFERENCE.md`](QUICK_REFERENCE.md) | Everyone | 5 min | Commands & cheat sheets |
| [`KAFKA_QUICKSTART.md`](KAFKA_QUICKSTART.md) | Beginners | 5 min | Setup & first run |
| [`KAFKA_INTEGRATION.md`](KAFKA_INTEGRATION.md) | Developers | 20 min | Complete API reference |
| [`ARCHITECTURE.md`](ARCHITECTURE.md) | Architects | 15 min | System design & diagrams |
| [`TROUBLESHOOTING.md`](TROUBLESHOOTING.md) | DevOps | 20 min | Problem solving |
| [`INTEGRATION_SUMMARY.md`](INTEGRATION_SUMMARY.md) | Managers | 10 min | Feature overview |
| [`COMPLETION_REPORT.md`](COMPLETION_REPORT.md) | Stakeholders | 5 min | Delivery summary |

### This Index
- **You are here**: Central navigation hub
- **Links to all docs**: Quick access to everything
- **Code examples**: Common patterns
- **File locations**: Where to find what

---

## 💾 Code Files

### New Kafka Components

```
services/ingest/
├── kafka_producer.py           # Send data to Kafka
├── kafka_stream_consumer.py    # Receive data from Kafka  
└── kafka_setup.py              # Manage topics & brokers

services/dq_engine/
└── realtime_processor.py       # Real-time quality analysis
```

### New Applications

```
├── stream_app.py               # Real-time dashboard (Streamlit)
└── demo_kafka.py               # Integration test suite
```

### Configuration

```
└── docker-compose.yml          # Kafka broker setup
```

### Updated Files

```
├── requirements.txt            # Added kafka-python
└── main_app.py                # Added quality score display
```

---

## 🚀 Quick Start Commands

### Setup (First Time Only)
```bash
# Install packages
pip install -r requirements.txt

# Start Kafka
docker-compose up -d

# Wait 30 seconds, then verify
docker-compose ps

# Test everything works
python demo_kafka.py
```

### Daily Use
```bash
# Terminal 1: Ensure Kafka is running
docker-compose up -d

# Terminal 2: Start dashboard
streamlit run stream_app.py

# Browser: Configure and start streaming
# http://localhost:8501
```

### Monitor
```bash
# Kafka health
docker-compose logs kafka | tail -20

# Kafka UI
# http://localhost:8080

# Consumer status
python -c "from services.ingest.kafka_stream_consumer import KafkaStreamConsumer; print(KafkaStreamConsumer().get_consumer_lag())"
```

---

## 🐍 Code Examples

### Example 1: Send Data
```python
from services.ingest.kafka_producer import KafkaDataProducer

producer = KafkaDataProducer(topic="smartdq_stream")

# Send one record
producer.send_record({
    'customer_id': 123,
    'amount': 99.99,
    'status': 'active'
})

# Send batch
data = [
    {'id': 1, 'value': 100},
    {'id': 2, 'value': 200},
    {'id': 3, 'value': 150},
]
producer.send_batch(data, key_field='id')

producer.close()
```

### Example 2: Receive & Analyze
```python
from services.ingest.kafka_stream_consumer import KafkaStreamConsumer
from services.dq_engine.realtime_processor import RealtimeDQProcessor

consumer = KafkaStreamConsumer(
    topic="smartdq_stream",
    batch_size=100
)
processor = RealtimeDQProcessor()

# Process streaming data
for batch in consumer.stream_batches():
    metrics = processor.process_batch(batch)
    
    print(f"Batch size: {len(batch)}")
    print(f"Completeness: {metrics['completeness']}")
    print(f"Anomalies: {metrics['anomalies']}")
    print(f"Duplicates: {metrics['duplicates']}")
    
    # Stop after 5 batches for demo
    if processor.get_aggregated_metrics()['batches_processed'] >= 5:
        break

consumer.close()
```

### Example 3: Manage Kafka
```python
from services.ingest.kafka_setup import KafkaSetupManager

# Check if running
if not KafkaSetupManager.check_kafka_available():
    print("Start Kafka: docker-compose up -d")
    exit()

# Create topic
KafkaSetupManager.create_topic(
    topic_name="my_stream",
    partitions=3,
    replication_factor=1
)

# List topics
topics = KafkaSetupManager.list_topics()
print(f"Available topics: {topics}")

# Get topic info
info = KafkaSetupManager.get_topic_info("smartdq_stream")
print(f"Partitions: {info['partitions']}")

# Generate test data
sent = KafkaSetupManager.generate_sample_data(num_records=1000)
print(f"Sent {sent} test records")
```

### Example 4: Dashboard
```python
# Just run it!
# streamlit run stream_app.py

# Then:
# 1. Configure Kafka host/port in sidebar
# 2. Set batch size and timeout
# 3. Click "Start Stream"
# 4. Watch real-time metrics!
```

---

## 📊 Data Quality Metrics Explained

### Completeness
- **What**: Missing value analysis per column
- **Example**: Column "email" is 98% complete (2% null values)
- **Use**: Identify data gaps

### Validity  
- **What**: Schema compliance and type checking
- **Example**: Column "age" has type mismatch (string instead of integer)
- **Use**: Catch data format issues

### Timeliness
- **What**: Message delay from source to processing
- **Example**: Average latency 245ms
- **Use**: Detect pipeline delays

### Anomalies
- **What**: Statistical outliers (Z-score > 3σ)
- **Example**: 2 anomalies in "amount" column (99th percentile values)
- **Use**: Detect unusual patterns

### Duplicates
- **What**: Exact record duplication
- **Example**: 3 duplicate records (3% of batch)
- **Use**: Identify data redundancy

### Schema Compliance
- **What**: Structure validation
- **Example**: "compliant: true" - all columns match expected types
- **Use**: Ensure consistency

---

## 🎯 Common Tasks

### Task: Send Data From CSV
```python
import pandas as pd
from services.ingest.kafka_producer import KafkaDataProducer

# Load CSV
df = pd.read_csv('data.csv')

# Send to Kafka
producer = KafkaDataProducer(topic="smartdq_stream")
records = df.to_dict('records')
sent = producer.send_batch(records, key_field='id')
print(f"Sent {sent} records")
producer.close()
```

### Task: Process Streaming Data
```python
from services.ingest.kafka_stream_consumer import KafkaStreamConsumer
from services.dq_engine.realtime_processor import RealtimeDQProcessor

consumer = KafkaStreamConsumer()
processor = RealtimeDQProcessor()

for batch in consumer.stream_batches():
    metrics = processor.process_batch(batch)
    
    # Alert on high anomaly rate
    if metrics['anomalies']:
        print(f"⚠️ Alert: {len(metrics['anomalies'])} anomalies detected!")
```

### Task: Monitor Consumer Performance
```python
from services.ingest.kafka_stream_consumer import KafkaStreamConsumer

consumer = KafkaStreamConsumer()
lag = consumer.get_consumer_lag()
print(f"Consumer lag by partition: {lag}")

# Good: lag < 100
# Warning: lag 100-1000
# Critical: lag > 1000
```

### Task: Check System Health
```python
from services.ingest.kafka_setup import KafkaSetupManager
import json

# Verify connection
if not KafkaSetupManager.check_kafka_available():
    print("❌ Kafka is DOWN")
else:
    print("✅ Kafka is UP")

# Check topics
topics = KafkaSetupManager.list_topics()
print(f"Topics: {', '.join(topics)}")

# Get detailed info
for topic in topics:
    if topic.startswith('smartdq'):
        info = KafkaSetupManager.get_topic_info(topic)
        print(f"  {topic}: {info['partitions']} partitions")
```

---

## 🔍 Troubleshooting Quick Links

| Problem | Solution | Link |
|---------|----------|------|
| Kafka won't start | See Docker setup | [TROUBLESHOOTING.md](TROUBLESHOOTING.md#connection-issues) |
| No data in dashboard | Generate test data | [TROUBLESHOOTING.md](TROUBLESHOOTING.md#consumer-no-data) |
| Slow processing | Tune batch size | [TROUBLESHOOTING.md](TROUBLESHOOTING.md#performance-issues) |
| High memory usage | Reduce window size | [TROUBLESHOOTING.md](TROUBLESHOOTING.md#high-memory-usage) |
| Consumer lag growing | Increase parallelism | [TROUBLESHOOTING.md](TROUBLESHOOTING.md#consumer-lag-growing) |

---

## 📈 Performance Tuning Guide

### For Maximum Throughput
```python
consumer = KafkaStreamConsumer(
    batch_size=500,              # Large batches
    batch_timeout_seconds=2      # Short timeout
)
processor = RealtimeDQProcessor(
    window_size=5000,            # Large window
    retention_hours=1            # Less history
)
```

### For Minimum Latency
```python
consumer = KafkaStreamConsumer(
    batch_size=20,               # Small batches
    batch_timeout_seconds=1      # Quick flush
)
processor = RealtimeDQProcessor(
    window_size=100,             # Small window
    retention_hours=0.5          # Minimal history
)
```

### For Resource Constraints
```python
consumer = KafkaStreamConsumer(
    batch_size=50,               # Medium batches
    batch_timeout_seconds=10     # Reasonable timeout
)
processor = RealtimeDQProcessor(
    window_size=100,             # Small window
    retention_hours=1            # Limited history
)
```

---

## 🎓 Learning Resources

### For Beginners
1. Start: [`KAFKA_QUICKSTART.md`](KAFKA_QUICKSTART.md)
2. Demo: `python demo_kafka.py`
3. Try: Use examples in this index
4. Explore: Dashboard UI

### For Developers
1. Study: [`KAFKA_INTEGRATION.md`](KAFKA_INTEGRATION.md) - API docs
2. Code: Check example projects
3. Integrate: Add to your pipeline
4. Scale: Use [`ARCHITECTURE.md`](ARCHITECTURE.md) patterns

### For DevOps
1. Setup: [`KAFKA_QUICKSTART.md`](KAFKA_QUICKSTART.md)
2. Understand: [`ARCHITECTURE.md`](ARCHITECTURE.md)
3. Monitor: [`TROUBLESHOOTING.md`](TROUBLESHOOTING.md)
4. Optimize: Performance tuning section above

### For Data Scientists
1. Explore: Sample data with demo
2. Analyze: Quality metrics output
3. Customize: Add ML models to processor
4. Experiment: Modify anomaly detection

---

## 📞 Support Workflow

### Issue Occurs
1. Check [`QUICK_REFERENCE.md`](QUICK_REFERENCE.md) for quick fix
2. Review [`TROUBLESHOOTING.md`](TROUBLESHOOTING.md) for your error
3. Check logs: `docker-compose logs kafka`
4. Run test: `python demo_kafka.py`

### Still Need Help?
1. Review [`KAFKA_INTEGRATION.md`](KAFKA_INTEGRATION.md) for API details
2. Check [`ARCHITECTURE.md`](ARCHITECTURE.md) for system design
3. Run test suite to isolate issue
4. Review code comments in source files

---

## ✅ Success Checklist

- [ ] Read [`KAFKA_QUICKSTART.md`](KAFKA_QUICKSTART.md)
- [ ] Run `docker-compose up -d`
- [ ] Run `python demo_kafka.py` (all tests pass)
- [ ] Launch `streamlit run stream_app.py`
- [ ] Configure Kafka in sidebar
- [ ] Click "Start Stream"
- [ ] See live metrics appear
- [ ] Read [`KAFKA_INTEGRATION.md`](KAFKA_INTEGRATION.md) for deep dive
- [ ] Try examples from this index
- [ ] Configure for your data

---

## 🔗 Navigation

```
Start Here → This Index
            ↓
Quick Path → QUICK_REFERENCE.md → streamlit run stream_app.py
            ↓
Learning Path → KAFKA_QUICKSTART.md → ARCHITECTURE.md → KAFKA_INTEGRATION.md
            ↓
Issues → TROUBLESHOOTING.md
            ↓
Full Details → COMPLETION_REPORT.md
```

---

## 🎊 You're All Set!

Everything you need is in this folder:

📁 **Documentation**: 
- KAFKA_QUICKSTART.md
- KAFKA_INTEGRATION.md
- ARCHITECTURE.md
- TROUBLESHOOTING.md
- QUICK_REFERENCE.md ← Start here!

📁 **Code**:
- stream_app.py (dashboard)
- demo_kafka.py (tests)
- services/ingest/kafka_*.py (production code)
- services/dq_engine/realtime_processor.py (analysis engine)

📁 **Config**:
- docker-compose.yml (Kafka setup)
- requirements.txt (dependencies)

---

## 🚀 Next Steps

1. **Right Now** (30 seconds):
   ```bash
   docker-compose up -d
   ```

2. **In 1 Minute**:
   ```bash
   python demo_kafka.py
   ```

3. **In 2 Minutes**:
   ```bash
   streamlit run stream_app.py
   ```

4. **In 5 Minutes**:
   - Open http://localhost:8501
   - Configure Kafka in sidebar
   - Click "Start Stream"
   - Watch real-time metrics!

---

## 📝 Version Info

- **Version**: 1.0 (Production Ready)
- **Date**: February 8, 2026
- **Status**: ✅ Complete & Tested
- **License**: Same as SmartDQ

---

## 🙏 Thank You!

Your SmartDQ platform now has enterprise-grade real-time data quality monitoring.

**Start with**: [`QUICK_REFERENCE.md`](QUICK_REFERENCE.md) or [`KAFKA_QUICKSTART.md`](KAFKA_QUICKSTART.md)

**Happy streaming!** 🚀

---

*Last updated: February 8, 2026*
*Questions? See TROUBLESHOOTING.md*
