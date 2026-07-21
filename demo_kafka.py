#!/usr/bin/env python
"""
Demo script for Kafka integration with SmartDQ.
Tests all components and generates sample data.
"""

import logging
import sys
from datetime import datetime

# Setup logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def test_kafka_connection(bootstrap_servers="localhost:9092"):
    """Test Kafka broker connection."""
    logger.info("=" * 60)
    logger.info("TESTING KAFKA CONNECTION")
    logger.info("=" * 60)
    
    try:
        from services.ingest.kafka_setup import KafkaSetupManager
        
        if KafkaSetupManager.check_kafka_available(bootstrap_servers):
            logger.info("✓ Kafka broker is available!")
            return True
        else:
            logger.error("✗ Kafka broker is not available")
            logger.info("Make sure Kafka is running:")
            logger.info("  docker-compose up -d")
            return False
    except Exception as e:
        logger.error(f"Error: {str(e)}")
        return False

def setup_topics(bootstrap_servers="localhost:9092"):
    """Create test topics."""
    logger.info("\n" + "=" * 60)
    logger.info("SETTING UP KAFKA TOPICS")
    logger.info("=" * 60)
    
    try:
        from services.ingest.kafka_setup import KafkaSetupManager
        
        topics = [
            ("smartdq_stream", 3, 1),
            ("smartdq_alerts", 1, 1),
            ("smartdq_remediation", 1, 1),
        ]
        
        for topic_name, partitions, replication in topics:
            logger.info(f"\nCreating topic: {topic_name}")
            success = KafkaSetupManager.create_topic(
                topic_name=topic_name,
                bootstrap_servers=bootstrap_servers,
                partitions=partitions,
                replication_factor=replication
            )
            if success:
                logger.info(f"✓ Topic '{topic_name}' created/verified")
            else:
                logger.warning(f"⚠ Topic '{topic_name}' creation issue")
        
        # List all topics
        logger.info("\nListing all topics:")
        available_topics = KafkaSetupManager.list_topics(bootstrap_servers)
        for topic in available_topics:
            if topic.startswith('smartdq'):
                info = KafkaSetupManager.get_topic_info(topic, bootstrap_servers)
                logger.info(f"  - {topic}: {info.get('partitions', 0)} partitions")
        
        return True
    except Exception as e:
        logger.error(f"Error: {str(e)}")
        return False

def generate_sample_data(bootstrap_servers="localhost:9092", num_records=100):
    """Generate and send sample data."""
    logger.info("\n" + "=" * 60)
    logger.info("GENERATING SAMPLE DATA")
    logger.info("=" * 60)
    
    try:
        from services.ingest.kafka_setup import KafkaSetupManager
        
        logger.info(f"Generating {num_records} sample records...")
        sent = KafkaSetupManager.generate_sample_data(
            num_records=num_records,
            topic="smartdq_stream",
            bootstrap_servers=bootstrap_servers
        )
        logger.info(f"✓ Successfully sent {sent} records to 'smartdq_stream'")
        return sent > 0
    except Exception as e:
        logger.error(f"Error: {str(e)}")
        return False

def test_consumer(bootstrap_servers="localhost:9092", num_batches=3):
    """Test consuming data from Kafka."""
    logger.info("\n" + "=" * 60)
    logger.info("TESTING KAFKA CONSUMER")
    logger.info("=" * 60)
    
    try:
        from services.ingest.kafka_stream_consumer import KafkaStreamConsumer
        from services.dq_engine.realtime_processor import RealtimeDQProcessor
        
        consumer = KafkaStreamConsumer(
            topic="smartdq_stream",
            bootstrap_servers=bootstrap_servers,
            batch_size=50
        )
        processor = RealtimeDQProcessor()
        
        logger.info(f"Consuming up to {num_batches} batches...")
        batch_count = 0
        total_records = 0
        
        for df_batch in consumer.stream_batches():
            batch_count += 1
            total_records += len(df_batch)
            
            # Process batch
            metrics = processor.process_batch(df_batch)
            
            logger.info(f"\n  Batch {batch_count}:")
            logger.info(f"    - Records: {len(df_batch)}")
            logger.info(f"    - Anomalies: {len(metrics['anomalies'])}")
            logger.info(f"    - Duplicates: {metrics['duplicates']['total_duplicates']}")
            
            if batch_count >= num_batches:
                break
        
        # Get aggregated metrics
        agg = processor.get_aggregated_metrics()
        logger.info(f"\n✓ Consumer test complete:")
        logger.info(f"  - Total batches: {agg['batches_processed']}")
        logger.info(f"  - Total records: {agg['total_records_processed']}")
        logger.info(f"  - Total anomalies: {agg['total_anomalies_detected']}")
        logger.info(f"  - Buffer size: {agg['buffer_size']}")
        
        consumer.close()
        return True
    except Exception as e:
        logger.error(f"Error: {str(e)}")
        return False

def test_producer(bootstrap_servers="localhost:9092"):
    """Test producing data to Kafka."""
    logger.info("\n" + "=" * 60)
    logger.info("TESTING KAFKA PRODUCER")
    logger.info("=" * 60)
    
    try:
        from services.ingest.kafka_producer import KafkaDataProducer
        
        producer = KafkaDataProducer(
            bootstrap_servers=bootstrap_servers,
            topic="smartdq_stream"
        )
        
        # Send test record
        test_record = {
            'test_id': 1,
            'value': 42,
            'message': 'Test record from demo',
            'timestamp': datetime.now().isoformat()
        }
        
        logger.info("Sending test record...")
        success = producer.send_record(test_record, key='test_1')
        
        if success:
            logger.info("✓ Test record sent successfully")
        else:
            logger.error("✗ Failed to send test record")
        
        producer.close()
        return success
    except Exception as e:
        logger.error(f"Error: {str(e)}")
        return False

def run_full_demo(bootstrap_servers="localhost:9092"):
    """Run complete demo of Kafka integration."""
    logger.info("\n")
    logger.info("╔" + "=" * 58 + "╗")
    logger.info("║" + " SmartDQ Kafka Integration Demo ".center(58) + "║")
    logger.info("╚" + "=" * 58 + "╝")
    
    results = {}
    
    # Step 1: Check connection
    results['connection'] = test_kafka_connection(bootstrap_servers)
    if not results['connection']:
        logger.error("\n✗ Cannot proceed without Kafka connection")
        return results
    
    # Step 2: Setup topics
    results['topics'] = setup_topics(bootstrap_servers)
    
    # Step 3: Generate sample data
    results['producer'] = test_producer(bootstrap_servers)
    
    # Step 4: Generate and test with more data
    results['data_generation'] = generate_sample_data(
        bootstrap_servers=bootstrap_servers,
        num_records=100
    )
    
    # Step 5: Test consumer
    results['consumer'] = test_consumer(bootstrap_servers, num_batches=2)
    
    # Summary
    logger.info("\n" + "=" * 60)
    logger.info("DEMO SUMMARY")
    logger.info("=" * 60)
    
    for test_name, success in results.items():
        status = "✓ PASSED" if success else "✗ FAILED"
        logger.info(f"{test_name.upper():.<50} {status}")
    
    all_passed = all(results.values())
    
    if all_passed:
        logger.info("\n✓ All tests passed! Kafka integration is working correctly.")
        logger.info("\nNext steps:")
        logger.info("  1. Run: streamlit run stream_app.py")
        logger.info("  2. Configure Kafka settings in sidebar")
        logger.info("  3. Click 'Start Stream' to monitor real-time data quality")
    else:
        logger.error("\n✗ Some tests failed. Check logs above for details.")
    
    return results

if __name__ == "__main__":
    bootstrap = "localhost:9092"
    
    if len(sys.argv) > 1:
        bootstrap = sys.argv[1]
    
    logger.info(f"Using Kafka broker: {bootstrap}\n")
    
    try:
        results = run_full_demo(bootstrap)
        exit_code = 0 if all(results.values()) else 1
    except KeyboardInterrupt:
        logger.info("\nDemo interrupted by user")
        exit_code = 1
    except Exception as e:
        logger.error(f"Unexpected error: {str(e)}")
        exit_code = 1
    
    sys.exit(exit_code)
