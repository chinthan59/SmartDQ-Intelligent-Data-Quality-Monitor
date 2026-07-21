# Stream Processing Mode - Quick Start

## Overview
The enhanced SmartDQ app now includes a **Stream Processing Mode** alongside the existing batch processing. Toggle between modes using the radio button at the top of the app.

## Quick Start (5 Minutes)

### 1. Start Kafka
```powershell
cd C:\Users\DELL\OneDrive\Desktop\SmartDQ
docker-compose up -d
```

### 2. Launch the App
```powershell
.\venv\Scripts\Activate.ps1
streamlit run main_app.py
```
Opens at: **http://localhost:8501**

### 3. Switch to Stream Mode
- At the top of the page, click **🔄 Stream** radio button
- The sidebar changes to show Kafka configuration

### 4. Configure Kafka
The defaults work if Kafka is running locally:
- **Kafka Host**: localhost
- **Kafka Port**: 9092  
- **Topic Name**: smartdq_stream

Adjust if your setup is different.

### 5. Start Streaming
1. Click **▶️ Start Stream** button
2. Should show ✓ Stream connected!

### 6. Send Data
In another terminal:
```powershell
python examples_realtime_input.py
# Choose option 1-10 to send sample data
```

### 7. Watch Metrics Update
The dashboard shows:
- ✅ Stream Status: 🟢 RUNNING
- ✅ Records Processed: Count increases
- ✅ Consumer Lag: Kafka offset lag
- ✅ Completeness: % non-null values
- ✅ Batch size and duplicates
- ✅ Trend chart (completeness over time)
- ✅ Recent records table

## Controls

### Stream Buttons
| Button | Action |
|--------|--------|
| **▶️ Start Stream** | Connect to Kafka and begin monitoring |
| **⏸️ Pause Stream** | Temporarily stop processing (keep connection) |
| **🔄 Reset** | Clear metrics and record count |
| **⏹️ Stop Stream** | Disconnect and stop processing |

## Configuration Options

### Sidebar Settings
- **Kafka Host**: IP or hostname of Kafka broker
- **Kafka Port**: Default 9092
- **Topic Name**: Default smartdq_stream
- **Batch Size**: 10-500 records (default 50)
- **Batch Timeout**: 1-30 seconds (default 10s)

## Metrics Explained

### Stream Status
- 🟢 RUNNING: Connected and processing
- 🔴 STOPPED: Not connected

### Records Processed
Total number of records consumed from Kafka since start

### Consumer Lag
Delay between latest message and current position (milliseconds)

### Completeness
Percentage of non-null values in current batch
- 90-100%: ✅ Excellent
- 70-89%: ⚠️ Fair
- < 70%: 🚨 Poor

### Batch Metrics
- **Records**: Count in current batch
- **Duplicates**: Exact duplicate rows detected
- **Columns**: Number of fields

### Trend Chart
Line chart showing completeness over time (last 100 batches)

### Recent Records
Table of first 10 records from current batch

## Example Workflows

### Workflow 1: Monitor E-Commerce Orders
```powershell
# Terminal 1: Kafka
docker-compose up -d

# Terminal 2: App
streamlit run main_app.py

# Switch to 🔄 Stream mode
# Click ▶️ Start Stream

# Terminal 3: Send orders
python examples_realtime_input.py
# Choose option 5 (E-Commerce Orders)

# Watch dashboard update with order metrics
```

### Workflow 2: Monitor Sensor Data
```powershell
# Same Kafka + App setup

# Terminal 3: Send sensor data
python examples_realtime_input.py
# Choose option 4 (Sensor Data Stream)

# Monitor completeness of temperature/humidity readings
```

### Workflow 3: Continuous Monitoring
```powershell
# Run custom data stream
python realtime_input.py json
# Paste JSON records repeatedly
# Or pipe from external data source

# Dashboard updates in real-time with quality metrics
```

## Troubleshooting

### "Kafka broker not available"
✅ Solution: Make sure Kafka is running
```powershell
docker ps  # Check if kafka container exists
docker-compose up -d  # Start if not running
Start-Sleep -Seconds 30  # Wait for startup
```

### "No module named kafka"
✅ Solution: Install kafka-python
```powershell
.\venv\Scripts\Activate.ps1
pip install kafka-python
```

### Stream shows no data
✅ Solutions:
1. Verify Kafka is running: `docker ps`
2. Verify data is being sent: Run `examples_realtime_input.py`
3. Check topic name matches: Default is `smartdq_stream`
4. Click **🔄 Reset** and try again

### Lag keeps increasing
✅ This means data is coming in faster than being processed
- Increase batch size in sidebar
- Or wait for processing to catch up

## Tips & Tricks

1. **Start with Example Data**: Use `examples_realtime_input.py` first to test
2. **Monitor Completeness**: Watch for drops in completeness % (data quality issues)
3. **Check Consumer Lag**: Low lag = real-time, high lag = processing bottleneck
4. **Pause to Inspect**: Use ⏸️ Pause to freeze metrics and examine data closely
5. **Reset Between Tests**: Click 🔄 Reset before testing new data sources

## Data Format

Records should be JSON objects:
```json
{"id": 1, "name": "Alice", "amount": 100.50, "timestamp": "2026-02-08T10:30:00"}
```

The stream processor accepts:
- **JSON objects** with any field names
- **Any data types** (strings, numbers, booleans, dates)
- **Any structure** (columns can vary between records)

## Performance Notes

- **Typical Throughput**: 100-1000 records/second
- **Latency**: 5-30 seconds end-to-end
- **Memory**: ~50MB for 100 batches
- **CPU**: < 5% on modern systems

## Integration with Other Tools

### Pipe External Data
```bash
# From Python script
python data_generator.py | python realtime_input.py json

# From command output
some_command | python realtime_input.py csv

# From file
cat data.json | python realtime_input.py json
```

### Custom Python Script
```python
from services.ingest.kafka_producer import KafkaDataProducer

producer = KafkaDataProducer(topic="smartdq_stream")

for record in your_data_generator():
    producer.send_record(record)

producer.close()
```

## Next Steps

1. ✅ Try batch mode first (📦 Batch) with a sample file
2. ✅ Switch to stream mode (🔄 Stream) and start monitoring
3. ✅ Connect your actual data source
4. ✅ Set up continuous monitoring
5. ✅ Customize quality rules as needed

---

## Quick Reference

```
Mode Selection:     Top of page, radio button (📦 Batch / 🔄 Stream)
Stream Control:     ▶️ Start | ⏸️ Pause | 🔄 Reset | ⏹️ Stop
Configuration:      Sidebar (Kafka settings)
Metrics Display:    Center of page (live updating)
Data Format:        JSON objects, any structure
Example Data:       python examples_realtime_input.py
```

**Ready to stream?** Click **🔄 Stream** at the top of the app! 🚀
