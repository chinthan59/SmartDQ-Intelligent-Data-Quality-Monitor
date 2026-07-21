# Kafka Integration Troubleshooting Guide

## Connection Issues

### ❌ "Connection refused" on localhost:9092

**Symptoms:**
```
Failed to connect to Kafka: Connection refused
```

**Solutions:**

1. **Check if Kafka is running:**
   ```bash
   docker-compose ps
   ```
   
   Should show:
   ```
   NAME                COMMAND             STATUS
   kafka               ...                 Up (healthy)
   zookeeper           ...                 Up
   ```

2. **Start Kafka:**
   ```bash
   docker-compose up -d
   ```

3. **Wait for Kafka to start:**
   ```bash
   # Check logs
   docker-compose logs kafka | grep "started"
   ```

4. **Test connection:**
   ```bash
   python -c "from services.ingest.kafka_setup import KafkaSetupManager; print(KafkaSetupManager.check_kafka_available())"
   ```

---

### ❌ "Network unreachable" or "No route to host"

**Cause:** Docker networking issue

**Solutions:**

1. **Check Docker network:**
   ```bash
   docker network ls
   docker network inspect smartdq-network
   ```

2. **Recreate containers:**
   ```bash
   docker-compose down -v
   docker-compose up -d
   ```

3. **Check firewall:**
   - Windows Firewall: Allow port 9092
   - Linux firewall: `sudo ufw allow 9092`

---

### ❌ Timeout when connecting

**Symptoms:**
```
Connection timeout after 10000ms
```

**Solutions:**

1. **Increase timeout:**
   ```python
   consumer = KafkaStreamConsumer(
       bootstrap_servers="localhost:9092",
       timeout_ms=30000  # 30 seconds
   )
   ```

2. **Check if Kafka is responsive:**
   ```bash
   nc -zv localhost 9092
   ```

3. **Check Docker resource limits:**
   ```bash
   docker stats kafka
   ```

---

## Topic Issues

### ❌ "Topic 'smartdq_stream' does not exist"

**Solutions:**

1. **Create topic:**
   ```python
   from services.ingest.kafka_setup import KafkaSetupManager
   KafkaSetupManager.create_topic("smartdq_stream")
   ```

2. **Or run demo to auto-create:**
   ```bash
   python demo_kafka.py
   ```

3. **Or use Kafka UI:**
   - Open http://localhost:8080
   - Create topic in UI

---

### ❌ "Topic already exists" error

**Ignore** - this is not an error. The topic exists and is ready to use.

---

### ❌ Cannot list topics

**Symptoms:**
```
Error listing topics: [list of errors]
```

**Solutions:**

1. **Verify Kafka is running:**
   ```bash
   docker-compose logs kafka | tail -50
   ```

2. **Check bootstrap server:**
   ```python
   # Make sure using correct host
   bootstrap = "localhost:9092"  # Not 0.0.0.0 or other IPs
   ```

3. **Restart Kafka:**
   ```bash
   docker-compose restart kafka
   ```

---

## Data Flow Issues

### ❌ Producer: "Failed to send message"

**Symptoms:**
```
Error sending message: ...
```

**Solutions:**

1. **Verify topic exists:**
   ```bash
   python demo_kafka.py
   ```

2. **Check Kafka broker space:**
   ```bash
   docker exec kafka df -h
   ```

3. **Check producer config:**
   ```python
   producer = KafkaDataProducer(
       bootstrap_servers="localhost:9092",
       topic="smartdq_stream"
   )
   ```

4. **Test with simple record:**
   ```python
   success = producer.send_record({'test': 'value'})
   print(f"Success: {success}")
   ```

---

### ❌ Consumer: "Consuming but no data"

**Symptoms:**
- Consumer connects but gets no data
- Waiting indefinitely

**Solutions:**

1. **Check if data exists in topic:**
   ```bash
   # Using Kafka UI at http://localhost:8080
   # Or check with:
   docker exec kafka kafka-run-class kafka.tools.JmxTool \
     --object-name kafka.server:type=BrokerTopicMetrics,name=MessagesInPerSec
   ```

2. **Generate sample data:**
   ```python
   from services.ingest.kafka_setup import KafkaSetupManager
   KafkaSetupManager.generate_sample_data(num_records=500)
   ```

3. **Check consumer group:**
   ```bash
   docker exec kafka kafka-consumer-groups.sh \
     --bootstrap-server localhost:9092 \
     --group smartdq_consumer_group \
     --describe
   ```

4. **Reset consumer offset:**
   ```python
   consumer = KafkaStreamConsumer(...)
   consumer.seek_to_latest()  # Start from new messages
   ```

---

### ❌ Consumer lag growing

**Symptoms:**
- Lag increases over time
- Consumer can't keep up

**Solutions:**

1. **Check consumer lag:**
   ```python
   consumer = KafkaStreamConsumer(...)
   lag = consumer.get_consumer_lag()
   print(lag)
   ```

2. **Increase batch size:**
   ```python
   consumer = KafkaStreamConsumer(
       batch_size=200,  # Increase from 50
       batch_timeout_seconds=5  # Reduce timeout
   )
   ```

3. **Add more consumers:**
   - Spin up multiple instances
   - Same consumer group
   - Different partitions automatically assigned

4. **Check processing time:**
   ```python
   import time
   start = time.time()
   metrics = processor.process_batch(df)
   print(f"Processing took {time.time() - start}s")
   ```

---

## Performance Issues

### ❌ High memory usage

**Symptoms:**
- Memory constantly increasing
- Eventually crashes

**Solutions:**

1. **Reduce window size:**
   ```python
   processor = RealtimeDQProcessor(
       window_size=100,  # Reduce from 1000
       retention_hours=1  # Reduce history
   )
   ```

2. **Process smaller batches:**
   ```python
   consumer = KafkaStreamConsumer(
       batch_size=20,  # Smaller batches
   )
   ```

3. **Monitor memory:**
   ```bash
   # In separate terminal
   watch -n 1 'ps aux | grep python'
   ```

---

### ❌ Slow processing

**Symptoms:**
- Batches taking long time
- Lag accumulating

**Solutions:**

1. **Profile the processor:**
   ```python
   import time
   
   start = time.time()
   metrics = processor.process_batch(df_batch)
   elapsed = time.time() - start
   
   print(f"Batch of {len(df_batch)} took {elapsed:.2f}s")
   print(f"Rate: {len(df_batch)/elapsed:.0f} records/sec")
   ```

2. **Optimize anomaly detection:**
   ```python
   # Edit realtime_processor.py
   # Skip Z-score for very large datasets
   if len(values) > 10000:
       # Use sampling instead
       sample = values.sample(10000)
   ```

3. **Use fewer checks:**
   - Comment out expensive checks
   - Enable only needed validations

---

## Data Quality Issues

### ❌ No anomalies detected

**Solutions:**

1. **Check data has variation:**
   ```python
   # Make sure your data has numeric columns
   df.select_dtypes(include=['number']).describe()
   ```

2. **Use more extreme test data:**
   ```python
   # Modify demo to include outliers
   records = [
       {'value': 100},
       {'value': 100},
       {'value': 5000},  # Outlier
   ]
   ```

---

### ❌ Too many false positives (anomalies)

**Solutions:**

1. **Adjust Z-score threshold:**
   ```python
   # In realtime_processor.py, change:
   if z_scores > 3:  # Change to > 4 or > 5
   ```

2. **Check data distribution:**
   ```python
   # Plot histogram
   import matplotlib.pyplot as plt
   df['column'].hist(bins=50)
   plt.show()
   ```

---

### ❌ Missing "kafka_timestamp"

**Symptoms:**
```
Timeliness metrics show 0 records with timestamps
```

**Solutions:**

1. **Make sure Kafka is providing timestamps:**
   ```python
   # Check consumer config
   consumer = KafkaStreamConsumer(...)
   # Timestamps are automatic in our consumer
   ```

2. **Add timestamp manually:**
   ```python
   # In your producer code
   from datetime import datetime
   record['_timestamp'] = datetime.now().isoformat()
   producer.send_record(record)
   ```

---

## Streamlit App Issues

### ❌ "Stream stops after a few batches"

**Solutions:**

1. **Check for rerun limits:**
   - Streamlit has default rerun limits
   - Add to `stream_app.py` top:
   ```python
   st.set_page_config(reruns_threshold=10000)
   ```

2. **Check for exceptions:**
   - Look at terminal output
   - Add more logging
   ```python
   import logging
   logging.basicConfig(level=logging.DEBUG)
   ```

3. **Increase timeout:**
   ```python
   consumer = KafkaStreamConsumer(
       topic="smartdq_stream",
       batch_size=50,
       batch_timeout_seconds=30  # Increase
   )
   ```

---

### ❌ Dashboard not updating

**Solutions:**

1. **Check if stream is running:**
   - Look for "● LIVE" indicator
   - Check sidebar status

2. **Verify data in Kafka:**
   ```bash
   python -c "
   from services.ingest.kafka_setup import KafkaSetupManager
   topics = KafkaSetupManager.list_topics()
   print(f'Topics: {topics}')
   "
   ```

3. **Check browser cache:**
   - Hard refresh (Ctrl+Shift+R)
   - Clear browser cache

4. **Check Streamlit server:**
   ```bash
   # Look for errors in terminal where streamlit runs
   streamlit run stream_app.py
   ```

---

### ❌ "Timeout" in Streamlit

**Solutions:**

1. **Increase session timeout:**
   - In `.streamlit/config.toml`:
   ```toml
   [client]
   sessionState.maxUploadSize = 200
   sessionTimeout.seconds = 3600
   ```

2. **Reduce batch processing:**
   ```python
   processor = RealtimeDQProcessor(window_size=100)
   ```

---

## Debug Mode

### Enable verbose logging

```python
import logging

logging.basicConfig(
    level=logging.DEBUG,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    handlers=[
        logging.FileHandler('smartdq_kafka.log'),
        logging.StreamHandler()
    ]
)
```

### Run test suite

```bash
python demo_kafka.py
```

Should show detailed output of each component.

---

## Getting Help

### Check logs

```bash
# Kafka logs
docker-compose logs kafka

# Zookeeper logs
docker-compose logs zookeeper

# Application logs (if you created one)
tail -f smartdq_kafka.log
```

### Useful commands

```bash
# Check Kafka topics
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --list

# Check consumer groups
docker exec kafka kafka-consumer-groups.sh --bootstrap-server localhost:9092 --list

# Check topic details
docker exec kafka kafka-topics.sh --bootstrap-server localhost:9092 --describe --topic smartdq_stream

# Monitor in real-time
docker stats kafka

# Check Kafka UI
# Open http://localhost:8080 in browser
```

### Python debugging

```python
# Test each component independently
from services.ingest.kafka_producer import KafkaDataProducer
from services.ingest.kafka_stream_consumer import KafkaStreamConsumer
from services.ingest.kafka_setup import KafkaSetupManager
from services.dq_engine.realtime_processor import RealtimeDQProcessor

# 1. Test connection
available = KafkaSetupManager.check_kafka_available()
print(f"Kafka available: {available}")

# 2. Test producer
producer = KafkaDataProducer()
sent = producer.send_record({'test': 'value'})
print(f"Message sent: {sent}")

# 3. Test consumer
consumer = KafkaStreamConsumer()
df = consumer.consume_batch()
print(f"Batch size: {len(df) if df is not None else 0}")

# 4. Test processor
if df is not None:
    metrics = RealtimeDQProcessor().process_batch(df)
    print(f"Metrics: {metrics.keys()}")
```

---

## Quick Restart

If everything is broken:

```bash
# Stop everything
docker-compose down -v

# Remove volumes
docker volume prune

# Start fresh
docker-compose up -d

# Wait 30 seconds for Kafka to start
sleep 30

# Test
python demo_kafka.py

# Run app
streamlit run stream_app.py
```

---

## Common Gotchas

| Issue | Solution |
|-------|----------|
| Using 0.0.0.0 instead of localhost | Use `localhost` for connection string |
| Kafka not fully started | Wait 30+ seconds after `docker-compose up` |
| Consumer created before producer | Restart consumer or reset offset |
| Port 9092 already in use | Change port in docker-compose.yml |
| Topic name typos | Use `list_topics()` to verify |
| DataFrame columns starting with `_kafka_` | These are Kafka metadata, filter them out |
| Memory growing indefinitely | Reduce `window_size` and `retention_hours` |
| No data in dashboard | Generate sample data with `generate_sample_data()` |

---

## Support Resources

- **Documentation**: See `KAFKA_INTEGRATION.md`
- **Quick Start**: See `KAFKA_QUICKSTART.md`
- **Architecture**: See `ARCHITECTURE.md`
- **Demo**: Run `python demo_kafka.py`
- **Kafka Logs**: `docker-compose logs kafka`
- **Kafka UI**: http://localhost:8080

---

Good luck! 🚀
