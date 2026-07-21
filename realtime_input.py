"""
Real-Time Kafka Input Tools for SmartDQ
Provides multiple ways to send real-time data to Kafka topics
"""

import json
import sys
import time
from datetime import datetime
from typing import Dict, List, Any
from services.ingest.kafka_producer import KafkaDataProducer
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class RealtimeKafkaInput:
    """Handle real-time input from various sources to Kafka"""
    
    def __init__(self, topic: str = "smartdq_stream", bootstrap_servers: str = "localhost:9092"):
        self.topic = topic
        self.bootstrap_servers = bootstrap_servers
        self.producer = KafkaDataProducer(bootstrap_servers, topic)
        self.record_count = 0
    
    def send_from_stdin(self):
        """Read JSON records from stdin and send to Kafka"""
        logger.info("📨 Reading from stdin (enter JSON records, one per line)")
        logger.info("   Type 'quit' or 'exit' to stop")
        logger.info("   Example: {\"id\": 1, \"name\": \"test\", \"value\": 100}")
        
        try:
            while True:
                try:
                    line = input(">> ").strip()
                    
                    if line.lower() in ['quit', 'exit', 'q']:
                        break
                    
                    if not line:
                        continue
                    
                    # Parse JSON
                    record = json.loads(line)
                    
                    # Add metadata
                    record['_input_timestamp'] = datetime.now().isoformat()
                    
                    # Send to Kafka
                    if self.producer.send_record(record):
                        self.record_count += 1
                        logger.info(f"✓ Record {self.record_count} sent: {list(record.keys())}")
                    else:
                        logger.error("✗ Failed to send record")
                
                except json.JSONDecodeError as e:
                    logger.error(f"Invalid JSON: {str(e)}")
                except KeyboardInterrupt:
                    break
        
        finally:
            logger.info(f"\n📊 Total records sent: {self.record_count}")
            self.producer.close()
    
    def send_from_csv_stdin(self, delimiter: str = ","):
        """Read CSV data from stdin and send to Kafka"""
        logger.info("📨 Reading CSV from stdin")
        logger.info("   Enter header line first")
        logger.info("   Then enter data rows (one per line)")
        logger.info("   Type 'quit' to stop")
        
        headers = None
        try:
            while True:
                try:
                    line = input(">> ").strip()
                    
                    if line.lower() in ['quit', 'exit', 'q']:
                        break
                    
                    if not line:
                        continue
                    
                    # First line is header
                    if headers is None:
                        headers = [h.strip() for h in line.split(delimiter)]
                        logger.info(f"Headers: {headers}")
                        continue
                    
                    # Parse CSV line
                    values = [v.strip() for v in line.split(delimiter)]
                    
                    if len(values) != len(headers):
                        logger.error(f"Column count mismatch: expected {len(headers)}, got {len(values)}")
                        continue
                    
                    # Create record
                    record = dict(zip(headers, values))
                    
                    # Try to convert numeric values
                    for key in record:
                        try:
                            if '.' in record[key]:
                                record[key] = float(record[key])
                            else:
                                record[key] = int(record[key])
                        except (ValueError, AttributeError):
                            pass
                    
                    record['_input_timestamp'] = datetime.now().isoformat()
                    
                    # Send to Kafka
                    if self.producer.send_record(record):
                        self.record_count += 1
                        logger.info(f"✓ Record {self.record_count} sent")
                    else:
                        logger.error("✗ Failed to send record")
                
                except KeyboardInterrupt:
                    break
        
        finally:
            logger.info(f"\n📊 Total records sent: {self.record_count}")
            self.producer.close()
    
    def send_interactive_form(self, fields: List[Dict[str, Any]]):
        """Interactive form for entering data"""
        logger.info("📨 Interactive Data Entry Form")
        logger.info("   Press Ctrl+C to exit\n")
        
        try:
            while True:
                record = {}
                
                for field in fields:
                    name = field['name']
                    field_type = field.get('type', 'string')
                    default = field.get('default', '')
                    
                    prompt = f"  {name}"
                    if default:
                        prompt += f" (default: {default})"
                    prompt += ": "
                    
                    try:
                        value = input(prompt).strip()
                        
                        if not value and default:
                            value = default
                        
                        # Type conversion
                        if field_type == 'int':
                            value = int(value) if value else 0
                        elif field_type == 'float':
                            value = float(value) if value else 0.0
                        elif field_type == 'bool':
                            value = value.lower() in ['true', 'yes', '1', 'y']
                        
                        record[name] = value
                    
                    except ValueError:
                        logger.error(f"Invalid value for {name}")
                        break
                else:
                    # All fields entered successfully
                    record['_input_timestamp'] = datetime.now().isoformat()
                    
                    if self.producer.send_record(record):
                        self.record_count += 1
                        logger.info(f"✓ Record {self.record_count} sent\n")
                    else:
                        logger.error("✗ Failed to send record\n")
        
        except KeyboardInterrupt:
            logger.info(f"\n📊 Total records sent: {self.record_count}")
        
        finally:
            self.producer.close()
    
    def send_from_python_generator(self, generator_func):
        """Send records from a Python generator function"""
        logger.info("📨 Sending records from generator")
        
        try:
            for record in generator_func():
                record['_input_timestamp'] = datetime.now().isoformat()
                
                if self.producer.send_record(record):
                    self.record_count += 1
                    logger.info(f"✓ Record {self.record_count} sent")
                else:
                    logger.error("✗ Failed to send record")
        
        finally:
            logger.info(f"\n📊 Total records sent: {self.record_count}")
            self.producer.close()
    
    def send_batch_loop(self, records: List[Dict[str, Any]], interval: float = 1.0):
        """Send a batch of records repeatedly with interval"""
        logger.info(f"📨 Sending {len(records)} records repeatedly every {interval}s")
        logger.info("   Press Ctrl+C to stop")
        
        try:
            iteration = 0
            while True:
                iteration += 1
                logger.info(f"\n📌 Iteration {iteration}:")
                
                for record in records:
                    record['_input_timestamp'] = datetime.now().isoformat()
                    record['_batch_iteration'] = iteration
                    
                    if self.producer.send_record(record):
                        self.record_count += 1
                    
                    time.sleep(interval / len(records))
        
        except KeyboardInterrupt:
            logger.info(f"\n📊 Total records sent: {self.record_count}")
        
        finally:
            self.producer.close()


def example_generator():
    """Example generator for streaming data"""
    import random
    for i in range(100):
        yield {
            'record_id': i,
            'value': random.uniform(0, 1000),
            'category': random.choice(['A', 'B', 'C']),
            'status': random.choice(['active', 'inactive'])
        }


if __name__ == "__main__":
    input_handler = RealtimeKafkaInput()
    
    if len(sys.argv) > 1:
        mode = sys.argv[1].lower()
    else:
        mode = "json"
    
    if mode == "json":
        # Read JSON objects from stdin
        input_handler.send_from_stdin()
    
    elif mode == "csv":
        # Read CSV data from stdin
        input_handler.send_from_csv_stdin()
    
    elif mode == "form":
        # Interactive form
        fields = [
            {'name': 'customer_id', 'type': 'int'},
            {'name': 'amount', 'type': 'float'},
            {'name': 'category', 'type': 'string'},
            {'name': 'status', 'type': 'string', 'default': 'active'}
        ]
        input_handler.send_interactive_form(fields)
    
    elif mode == "generator":
        # Use generator function
        input_handler.send_from_python_generator(example_generator)
    
    elif mode == "batch":
        # Send batch repeatedly
        sample_data = [
            {'id': 1, 'value': 100, 'timestamp': datetime.now().isoformat()},
            {'id': 2, 'value': 200, 'timestamp': datetime.now().isoformat()},
            {'id': 3, 'value': 150, 'timestamp': datetime.now().isoformat()},
        ]
        input_handler.send_batch_loop(sample_data, interval=2.0)
    
    else:
        print("""
Usage: python realtime_input.py [mode]

Modes:
  json      - Read JSON objects from stdin (default)
  csv       - Read CSV data from stdin
  form      - Interactive form entry
  generator - Use Python generator for data
  batch     - Send batch repeatedly with interval

Examples:
  python realtime_input.py json
  python realtime_input.py csv
  python realtime_input.py form
  echo '{"id": 1, "value": 100}' | python realtime_input.py json
        """)
