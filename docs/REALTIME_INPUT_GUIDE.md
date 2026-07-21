# Real-Time Input to Kafka Topics - Complete Guide

## Overview

There are multiple ways to send real-time data to Kafka topics in SmartDQ:

1. **Direct Python API** - Programmatic control
2. **CLI Tool** - Command-line input
3. **Interactive Forms** - User-friendly input
4. **File Streaming** - From files/pipes
5. **Generators** - From Python functions
6. **Web API** - HTTP endpoints (advanced)

---

## Method 1: Direct Python API (Most Control)

### Basic Single Record

```python
from services.ingest.kafka_producer import KafkaDataProducer

producer = KafkaDataProducer(topic="smartdq_stream")

# Send one record
record = {
    'customer_id': 123,
    'amount': 99.99,
    'status': 'active',
    'timestamp': '2026-02-08T16:45:00'
}

producer.send_record(record, key='customer_123')
producer.close()
```

### Batch of Records

```python
producer = KafkaDataProducer(topic="smartdq_stream")

records = [
    {'id': 1, 'value': 100, 'category': 'A'},
    {'id': 2, 'value': 200, 'category': 'B'},
    {'id': 3, 'value': 150, 'category': 'C'},
]

sent = producer.send_batch(records, key_field='id')
print(f"Sent {sent} records")

producer.close()
```

### Continuous Stream

```python
from services.ingest.kafka_producer import KafkaDataProducer
import time
import random

producer = KafkaDataProducer(topic="smartdq_stream")

# Send 100 records with 1-second interval
for i in range(100):
    record = {
        'record_id': i,
        'value': random.uniform(0, 1000),
        'timestamp': datetime.now().isoformat()
    }
    producer.send_record(record)
    time.sleep(1)

producer.close()
```

---

## Method 2: CLI Tool - Interactive Input

### JSON Input Mode

```bash
python realtime_input.py json
```

Then type JSON records:
```
>> {"id": 1, "name": "John", "amount": 100}
>> {"id": 2, "name": "Jane", "amount": 200}
>> quit
```

### CSV Input Mode

```bash
python realtime_input.py csv
```

Then enter:
```
>> id,name,amount,status
>> 1,John,100,active
>> 2,Jane,200,inactive
>> quit
```

### Interactive Form Mode

```bash
python realtime_input.py form
```

Example output:
```
Interactive Data Entry Form
   Press Ctrl+C to exit

  customer_id (default: ): 123
  amount (default: ): 99.99
  category (default: ): A
  status (default: active): 
✓ Record 1 sent
```

---

## Method 3: Piping from Other Commands

### From Echo

```bash
echo '{"id": 1, "value": 100}' | python realtime_input.py json
```

### From File

```bash
cat data.json | python realtime_input.py json
```

### From CSV File

```bash
cat data.csv | python realtime_input.py csv
```

### From Curl/API

```bash
curl -s https://api.example.com/data | python realtime_input.py json
```

---

## Method 4: Generator Mode

```bash
python realtime_input.py generator
```

Or create custom generator:

```python
from realtime_input import RealtimeKafkaInput

def my_data_generator():
    """Generate data from external source"""
    import requests
    
    while True:
        # Fetch from API
        response = requests.get('https://api.example.com/data')
        data = response.json()
        yield data
        
        time.sleep(1)  # 1-second interval

input_handler = RealtimeKafkaInput()
input_handler.send_from_python_generator(my_data_generator)
```

---

## Method 5: Batch Repeated Mode

```bash
python realtime_input.py batch
```

Sends sample records repeatedly at fixed intervals.

---

## Method 6: Advanced - From Database

```python
from services.ingest.kafka_producer import KafkaDataProducer
import sqlite3
import time

def stream_from_database():
    """Stream records from database to Kafka"""
    producer = KafkaDataProducer(topic="smartdq_stream")
    
    conn = sqlite3.connect('data.db')
    cursor = conn.cursor()
    
    last_id = 0
    while True:
        # Get new records
        cursor.execute("SELECT * FROM users WHERE id > ? ORDER BY id", (last_id,))
        rows = cursor.fetchall()
        
        for row in rows:
            record = {
                'id': row[0],
                'name': row[1],
                'email': row[2],
                'amount': row[3]
            }
            producer.send_record(record)
            last_id = row[0]
        
        time.sleep(5)  # Check every 5 seconds
    
    producer.close()

stream_from_database()
```

---

## Method 7: Advanced - Real-Time API Endpoint

```python
from flask import Flask, request, jsonify
from services.ingest.kafka_producer import KafkaDataProducer
import threading

app = Flask(__name__)
producer = KafkaDataProducer(topic="smartdq_stream")

@app.route('/api/send', methods=['POST'])
def send_record():
    """HTTP endpoint to send records to Kafka"""
    try:
        data = request.json
        success = producer.send_record(data)
        
        return jsonify({
            'status': 'success' if success else 'failed',
            'message': 'Record sent to Kafka'
        }), 200 if success else 500
    
    except Exception as e:
        return jsonify({'error': str(e)}), 400

@app.route('/api/batch', methods=['POST'])
def send_batch():
    """Send multiple records"""
    try:
        records = request.json['records']
        sent = producer.send_batch(records)
        
        return jsonify({
            'status': 'success',
            'records_sent': sent
        }), 200
    
    except Exception as e:
        return jsonify({'error': str(e)}), 400

if __name__ == '__main__':
    app.run(host='0.0.0.0', port=5000)
```

Usage:
```bash
# Send single record
curl -X POST http://localhost:5000/api/send \
  -H "Content-Type: application/json" \
  -d '{"id": 1, "value": 100}'

# Send batch
curl -X POST http://localhost:5000/api/batch \
  -H "Content-Type: application/json" \
  -d '{
    "records": [
      {"id": 1, "value": 100},
      {"id": 2, "value": 200}
    ]
  }'
```

---

## Method 8: From Pandas DataFrame

```python
import pandas as pd
from services.ingest.kafka_producer import KafkaDataProducer

producer = KafkaDataProducer(topic="smartdq_stream")

# Load data
df = pd.read_csv('data.csv')

# Stream records
for _, row in df.iterrows():
    record = row.to_dict()
    producer.send_record(record)
    time.sleep(0.1)  # Add delay between records

producer.close()
```

---

## Real-Time Input Scenarios

### Scenario 1: Sensor Data Stream

```python
import random
import time
from datetime import datetime
from services.ingest.kafka_producer import KafkaDataProducer

producer = KafkaDataProducer(topic="smartdq_stream")

print("📊 Streaming sensor data (Ctrl+C to stop)")

try:
    while True:
        record = {
            'sensor_id': random.randint(1, 10),
            'temperature': 20 + random.gauss(0, 5),
            'humidity': 50 + random.gauss(0, 10),
            'pressure': 1013 + random.gauss(0, 2),
            'timestamp': datetime.now().isoformat()
        }
        
        producer.send_record(record)
        print(f"✓ Sent: {record['sensor_id']} - T:{record['temperature']:.1f}°C")
        
        time.sleep(1)  # 1 record per second

except KeyboardInterrupt:
    print("\nStopped")
finally:
    producer.close()
```

### Scenario 2: User Activity Stream

```python
import random
from datetime import datetime
from services.ingest.kafka_producer import KafkaDataProducer

producer = KafkaDataProducer(topic="smartdq_stream")

user_ids = [101, 102, 103, 104, 105]
actions = ['login', 'purchase', 'logout', 'view', 'click']

print("👥 Streaming user activity (Ctrl+C to stop)")

try:
    count = 0
    while True:
        record = {
            'user_id': random.choice(user_ids),
            'action': random.choice(actions),
            'timestamp': datetime.now().isoformat(),
            'amount': random.uniform(0, 1000) if random.choice(actions) == 'purchase' else 0
        }
        
        producer.send_record(record)
        count += 1
        print(f"✓ Activity {count}: {record['user_id']} - {record['action']}")
        
        time.sleep(random.uniform(0.5, 2))

except KeyboardInterrupt:
    print(f"\nTotal: {count} activities")
finally:
    producer.close()
```

### Scenario 3: E-Commerce Orders Stream

```python
import random
from datetime import datetime
from services.ingest.kafka_producer import KafkaDataProducer

producer = KafkaDataProducer(topic="smartdq_stream")

print("🛍️ Streaming orders (Ctrl+C to stop)")

try:
    order_id = 1000
    while True:
        order = {
            'order_id': order_id,
            'customer_id': random.randint(1, 100),
            'product_id': random.randint(1, 50),
            'quantity': random.randint(1, 5),
            'price': round(random.uniform(10, 500), 2),
            'status': random.choice(['pending', 'confirmed', 'shipped']),
            'timestamp': datetime.now().isoformat()
        }
        
        producer.send_record(order)
        print(f"✓ Order {order_id}: ${order['price']} x {order['quantity']}")
        
        order_id += 1
        time.sleep(random.uniform(1, 3))

except KeyboardInterrupt:
    print(f"\nTotal orders: {order_id - 1000}")
finally:
    producer.close()
```

---

## Monitoring Real-Time Input

### Check Records Arriving

```bash
# Run in another terminal
streamlit run stream_app.py
```

### Verify with Consumer

```bash
python -c "
from services.ingest.kafka_stream_consumer import KafkaStreamConsumer

consumer = KafkaStreamConsumer()
for i, batch in enumerate(consumer.stream_batches()):
    print(f'Batch {i+1}: {len(batch)} records')
    print(batch.head())
    if i >= 2:
        break
consumer.close()
"
```

---

## Performance Tips

### For High Volume
```python
# Use batch sending
records = [...]
producer.send_batch(records)  # Faster than individual records
```

### For Real-Time Responsiveness
```python
# Keep producer connection open
producer = KafkaDataProducer()
for record in stream:
    producer.send_record(record)
# Close when done
producer.close()
```

### For Reliability
```python
# Verify each send
if producer.send_record(record):
    print("✓ Record confirmed")
else:
    print("✗ Record failed")
    # Retry logic
```

---

## Error Handling

```python
from services.ingest.kafka_producer import KafkaDataProducer
import logging

logging.basicConfig(level=logging.DEBUG)

producer = KafkaDataProducer()

try:
    record = {'id': 1, 'value': 100}
    success = producer.send_record(record)
    
    if not success:
        print("Record send failed")
        # Implement retry or queue
except Exception as e:
    print(f"Error: {e}")
    # Handle connection errors
finally:
    producer.close()
```

---

## Quick Reference

| Method | Use Case | Command |
|--------|----------|---------|
| Python API | Programmatic control | `producer.send_record()` |
| CLI JSON | Quick testing | `python realtime_input.py json` |
| CLI CSV | Bulk data | `python realtime_input.py csv` |
| CLI Form | User-friendly | `python realtime_input.py form` |
| Piping | Integration | `cat data.json \| python realtime_input.py json` |
| Generator | Custom logic | `python realtime_input.py generator` |
| API Server | Remote access | Flask endpoint |
| Database | Continuous sync | Query loop |

---

## Summary

**Fastest to setup:** CLI tool (`python realtime_input.py json`)

**Most powerful:** Direct Python API

**Best for production:** API server or generator loop

**Recommended for SmartDQ:** Combination approach
- Use CLI tools for testing
- Use Python API for applications
- Use API server for external integrations
