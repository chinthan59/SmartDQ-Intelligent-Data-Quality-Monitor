#!/usr/bin/env python
"""
Continuous Kafka data producer for SmartDQ.
Sends sample data continuously to the Kafka stream.
"""

import logging
import sys
import time
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
from services.ingest.kafka_producer import KafkaDataProducer
from services.ingest.kafka_setup import KafkaSetupManager

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)


def generate_sample_record(record_id):
    """Generate a single sample record with realistic data, including missing values."""
    # Define fields and their missing probability (0.0 = never missing, 0.3 = 30% chance of missing)
    missing_probability = {
        'name': 0.05,
        'value': 0.1,
        'amount': 0.15,
        'status': 0.08,
        'category': 0.12,
        'score': 0.2,
        'flag': 0.06
    }
    
    record = {
        'record_id': record_id,  # Never missing
        'timestamp': datetime.now().isoformat(),  # Never missing
        'name': f'Record_{record_id}' if np.random.random() > missing_probability['name'] else None,
        'value': int(np.random.randint(1, 1000)) if np.random.random() > missing_probability['value'] else None,
        'amount': float(round(np.random.uniform(10, 5000), 2)) if np.random.random() > missing_probability['amount'] else None,
        'status': str(np.random.choice(['Active', 'Inactive', 'Pending'], p=[0.7, 0.2, 0.1])) if np.random.random() > missing_probability['status'] else None,
        'category': str(np.random.choice(['A', 'B', 'C', 'D'])) if np.random.random() > missing_probability['category'] else None,
        'score': float(round(np.random.uniform(0, 100), 2)) if np.random.random() > missing_probability['score'] else None,
        'flag': int(np.random.choice([0, 1], p=[0.9, 0.1])) if np.random.random() > missing_probability['flag'] else None
    }
    
    return record


def continuous_produce(bootstrap_servers="localhost:9092", 
                       topic="smartdq_stream",
                       interval=0.5,
                       batch_size=1):
    """
    Continuously produce data to Kafka.
    
    Args:
        bootstrap_servers: Kafka broker address
        topic: Target Kafka topic
        interval: Interval in seconds between messages (can be < 1 for fast production)
        batch_size: Number of records to send in each interval
    """
    
    logger.info(f"Starting continuous producer...")
    logger.info(f"Bootstrap servers: {bootstrap_servers}")
    logger.info(f"Topic: {topic}")
    logger.info(f"Sending {batch_size} record(s) every {interval} second(s)")
    
    # Check Kafka availability
    if not KafkaSetupManager.check_kafka_available(bootstrap_servers):
        logger.error("❌ Kafka broker not available!")
        logger.info("Make sure Kafka is running: docker-compose up -d")
        return False
    
    logger.info("✓ Kafka broker is available")
    
    # Create topic if not exists
    KafkaSetupManager.create_topic(topic, bootstrap_servers=bootstrap_servers)
    
    try:
        producer = KafkaDataProducer(
            bootstrap_servers=bootstrap_servers,
            topic=topic
        )
        
        logger.info("✓ Connected to Kafka")
        logger.info("📤 Starting continuous data stream...\n")
        
        record_id = 0
        start_time = time.time()
        total_messages = 0
        
        try:
            while True:
                for _ in range(batch_size):
                    record_id += 1
                    record = generate_sample_record(record_id)
                    
                    # Send record
                    success = producer.send_record(record, key=f'record_{record_id}')
                    
                    if success:
                        total_messages += 1
                        # Print progress every 10 messages
                        if total_messages % 10 == 0:
                            elapsed = time.time() - start_time
                            rate = total_messages / elapsed
                            logger.info(f"✓ Sent {total_messages} records ({rate:.1f} msg/sec)")
                
                # Wait before next batch
                time.sleep(interval)
        
        except KeyboardInterrupt:
            logger.info("\n\n⏹️  Producer stopped by user")
        
        finally:
            elapsed = time.time() - start_time
            producer.close()
            logger.info(f"\n📊 Session Summary:")
            logger.info(f"  Total messages sent: {total_messages}")
            logger.info(f"  Duration: {elapsed:.1f} seconds")
            logger.info(f"  Average rate: {total_messages/elapsed:.1f} messages/second")
            logger.info(f"\n✓ Producer closed successfully")
        
        return True
    
    except Exception as e:
        logger.error(f"❌ Producer error: {str(e)}")
        return False


if __name__ == "__main__":
    bootstrap_servers = "localhost:9092"
    topic = "smartdq_stream"
    interval = 0.5  # Send a record every 0.5 seconds
    batch_size = 1
    
    # Parse command line arguments
    if len(sys.argv) > 1:
        bootstrap_servers = sys.argv[1]
    if len(sys.argv) > 2:
        interval = float(sys.argv[2])
    if len(sys.argv) > 3:
        batch_size = int(sys.argv[3])
    
    logger.info("╔" + "=" * 58 + "╗")
    logger.info("║" + " SmartDQ Continuous Data Producer ".center(58) + "║")
    logger.info("╚" + "=" * 58 + "╝\n")
    
    continuous_produce(bootstrap_servers, topic, interval, batch_size)
