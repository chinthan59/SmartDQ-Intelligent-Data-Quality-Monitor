import subprocess
import logging
import time
import os
import platform
from typing import Optional
import json

logger = logging.getLogger(__name__)

class KafkaSetupManager:
    """Manages Kafka setup, configuration, and utilities."""
    
    @staticmethod
    def check_kafka_available(bootstrap_servers: str = "localhost:9092") -> bool:
        """
        Check if Kafka broker is available.
        
        Args:
            bootstrap_servers: Kafka broker address
            
        Returns:
            bool: True if Kafka is available
        """
        try:
            from kafka import KafkaProducer
            producer = KafkaProducer(
                bootstrap_servers=bootstrap_servers.split(','),
                request_timeout_ms=5000
            )
            producer.close()
            logger.info(f"Kafka broker available at {bootstrap_servers}")
            return True
        except Exception as e:
            logger.error(f"Kafka broker not available: {str(e)}")
            return False
    
    @staticmethod
    def create_topic(
        topic_name: str,
        bootstrap_servers: str = "localhost:9092",
        partitions: int = 3,
        replication_factor: int = 1,
        retention_ms: int = 86400000  # 24 hours default
    ) -> bool:
        """
        Create a Kafka topic using kafka-topics.sh.
        
        Args:
            topic_name: Name of topic to create
            bootstrap_servers: Kafka broker address
            partitions: Number of partitions
            replication_factor: Replication factor
            retention_ms: Message retention in milliseconds
            
        Returns:
            bool: True if successful
        """
        try:
            # Try using kafka-python AdminClient (more reliable)
            from kafka.admin import KafkaAdminClient, NewTopic
            
            admin_client = KafkaAdminClient(
                bootstrap_servers=bootstrap_servers.split(',')
            )
            
            topic_list = [
                NewTopic(
                    name=topic_name,
                    num_partitions=partitions,
                    replication_factor=replication_factor,
                    topic_configs={
                        'retention.ms': str(retention_ms)
                    }
                )
            ]
            
            fs = admin_client.create_topics(new_topics=topic_list, validate_only=False)
            
            for topic, f in fs.items():
                try:
                    f.result()  # Wait for operation to complete
                    logger.info(f"Topic '{topic}' created successfully")
                except Exception as e:
                    logger.warning(f"Topic creation issue for '{topic}': {str(e)}")
            
            admin_client.close()
            return True
        
        except Exception as e:
            logger.error(f"Error creating topic: {str(e)}")
            return False
    
    @staticmethod
    def list_topics(bootstrap_servers: str = "localhost:9092") -> list:
        """
        List all available Kafka topics.
        
        Args:
            bootstrap_servers: Kafka broker address
            
        Returns:
            list: List of topic names
        """
        try:
            from kafka.admin import KafkaAdminClient
            
            admin_client = KafkaAdminClient(
                bootstrap_servers=bootstrap_servers.split(',')
            )
            
            metadata = admin_client.describe_cluster()
            topics = admin_client.list_topics()
            
            admin_client.close()
            return list(topics.keys())
        
        except Exception as e:
            logger.error(f"Error listing topics: {str(e)}")
            return []
    
    @staticmethod
    def delete_topic(topic_name: str, bootstrap_servers: str = "localhost:9092") -> bool:
        """
        Delete a Kafka topic.
        
        Args:
            topic_name: Name of topic to delete
            bootstrap_servers: Kafka broker address
            
        Returns:
            bool: True if successful
        """
        try:
            from kafka.admin import KafkaAdminClient
            
            admin_client = KafkaAdminClient(
                bootstrap_servers=bootstrap_servers.split(',')
            )
            
            fs = admin_client.delete_topics(topics=[topic_name])
            
            for topic, f in fs.items():
                try:
                    f.result()
                    logger.info(f"Topic '{topic}' deleted successfully")
                except Exception as e:
                    logger.warning(f"Topic deletion issue for '{topic}': {str(e)}")
            
            admin_client.close()
            return True
        
        except Exception as e:
            logger.error(f"Error deleting topic: {str(e)}")
            return False
    
    @staticmethod
    def get_topic_info(topic_name: str, bootstrap_servers: str = "localhost:9092") -> dict:
        """
        Get detailed information about a topic.
        
        Args:
            topic_name: Name of topic
            bootstrap_servers: Kafka broker address
            
        Returns:
            dict: Topic information
        """
        try:
            from kafka.admin import KafkaAdminClient
            
            admin_client = KafkaAdminClient(
                bootstrap_servers=bootstrap_servers.split(',')
            )
            
            metadata = admin_client.describe_topics([topic_name])
            topic_description = metadata[topic_name]
            
            info = {
                'name': topic_name,
                'partitions': len(topic_description.partitions),
                'replication_factor': len(topic_description.partitions[0].replicas) if topic_description.partitions else 0,
                'partition_details': [
                    {
                        'partition': p.partition,
                        'leader': p.leader,
                        'replicas': p.replicas,
                        'in_sync_replicas': p.isr
                    }
                    for p in topic_description.partitions
                ]
            }
            
            admin_client.close()
            return info
        
        except Exception as e:
            logger.error(f"Error getting topic info: {str(e)}")
            return {}
    
    @staticmethod
    def generate_sample_data(
        num_records: int = 100,
        topic: str = "smartdq_stream",
        bootstrap_servers: str = "localhost:9092"
    ) -> int:
        """
        Generate sample data and send to Kafka topic.
        
        Args:
            num_records: Number of records to generate
            topic: Target Kafka topic
            bootstrap_servers: Kafka broker address
            
        Returns:
            int: Number of records sent
        """
        try:
            from services.ingest.kafka_producer import KafkaDataProducer
            import random
            from datetime import datetime, timedelta
            
            producer = KafkaDataProducer(bootstrap_servers=bootstrap_servers, topic=topic)
            
            sent_count = 0
            base_date = datetime.now() - timedelta(days=30)
            
            for i in range(num_records):
                record = {
                    'record_id': i + 1,
                    'value1': random.uniform(0, 1000),
                    'value2': random.randint(0, 100),
                    'category': random.choice(['A', 'B', 'C', 'D']),
                    'status': random.choice(['active', 'inactive', 'pending']),
                    'timestamp': (base_date + timedelta(seconds=i*30)).isoformat(),
                    'data_quality_score': random.uniform(70, 100)
                }
                
                if producer.send_record(record):
                    sent_count += 1
                
                if (i + 1) % 10 == 0:
                    logger.info(f"Generated {i + 1}/{num_records} records")
            
            producer.close()
            logger.info(f"Successfully sent {sent_count} records to {topic}")
            return sent_count
        
        except Exception as e:
            logger.error(f"Error generating sample data: {str(e)}")
            return 0
