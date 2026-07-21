from kafka import KafkaProducer
import json
import logging
from typing import Dict, Any, Optional

logger = logging.getLogger(__name__)

class KafkaDataProducer:
    """Kafka producer for sending data to topics."""
    
    def __init__(self, bootstrap_servers="localhost:9092", topic="smartdq_stream"):
        """
        Initialize Kafka producer.
        
        Args:
            bootstrap_servers: Kafka broker addresses
            topic: Default topic name
        """
        self.bootstrap_servers = bootstrap_servers.split(',') if isinstance(bootstrap_servers, str) else bootstrap_servers
        self.topic = topic
        self.producer = None
        self._connect()
    
    def _connect(self):
        """Establish connection to Kafka broker."""
        try:
            self.producer = KafkaProducer(
                bootstrap_servers=self.bootstrap_servers,
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',
                retries=3
            )
            logger.info(f"Connected to Kafka broker: {self.bootstrap_servers}")
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {str(e)}")
            raise
    
    def send_record(self, data: Dict[str, Any], key: Optional[str] = None) -> bool:
        """
        Send a single record to Kafka topic.
        
        Args:
            data: Dictionary containing record data
            key: Optional partition key
            
        Returns:
            bool: True if successful, False otherwise
        """
        try:
            future = self.producer.send(self.topic, value=data, key=key.encode() if key else None)
            record_metadata = future.get(timeout=10)
            logger.debug(f"Message sent to partition {record_metadata.partition}")
            return True
        except Exception as e:
            logger.error(f"Error sending message: {str(e)}")
            return False
    
    def send_batch(self, records: list, key_field: Optional[str] = None) -> int:
        """
        Send multiple records to Kafka topic.
        
        Args:
            records: List of dictionaries
            key_field: Field name to use as partition key
            
        Returns:
            int: Number of successfully sent records
        """
        sent_count = 0
        for record in records:
            key = str(record.get(key_field)) if key_field else None
            if self.send_record(record, key):
                sent_count += 1
        
        self.producer.flush()
        return sent_count
    
    def close(self):
        """Close the producer connection."""
        if self.producer:
            self.producer.flush()
            self.producer.close()
            logger.info("Kafka producer closed")
