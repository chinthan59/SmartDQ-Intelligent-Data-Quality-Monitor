from kafka import KafkaConsumer, TopicPartition
import pandas as pd
import json
import logging
from typing import Generator, List, Dict, Any, Optional
from datetime import datetime, timedelta
import threading

logger = logging.getLogger(__name__)

class KafkaStreamConsumer:
    """Enhanced Kafka consumer for real-time data quality processing."""
    
    def __init__(
        self,
        topic: str = "smartdq_stream",
        bootstrap_servers: str = "localhost:9092",
        group_id: str = "smartdq_consumer_group",
        batch_size: int = 50,
        batch_timeout_seconds: int = 10
    ):
        """
        Initialize Kafka stream consumer.
        
        Args:
            topic: Kafka topic name
            bootstrap_servers: Kafka broker addresses
            group_id: Consumer group ID
            batch_size: Number of records per batch
            batch_timeout_seconds: Max wait time before flushing batch
        """
        self.topic = topic
        self.bootstrap_servers = bootstrap_servers.split(',') if isinstance(bootstrap_servers, str) else bootstrap_servers
        self.group_id = group_id
        self.batch_size = batch_size
        self.batch_timeout = batch_timeout_seconds
        self.consumer = None
        self.running = False
        self._connect()
    
    def _connect(self):
        """Establish connection to Kafka."""
        try:
            self.consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=self.bootstrap_servers,
                group_id=self.group_id,
                auto_offset_reset='latest',
                enable_auto_commit=True,
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                max_poll_records=self.batch_size,
                session_timeout_ms=30000
            )
            logger.info(f"Connected to Kafka topic: {self.topic}")
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {str(e)}")
            raise
    
    def consume_batch(self, timeout_ms: int = 5000) -> Optional[pd.DataFrame]:
        """
        Consume a batch of messages.
        
        Args:
            timeout_ms: Timeout in milliseconds
            
        Returns:
            DataFrame with batch data or None if timeout
        """
        try:
            messages = self.consumer.poll(timeout_ms=timeout_ms, max_records=self.batch_size)
            
            if not messages:
                return None
            
            batch = []
            for topic_partition, records in messages.items():
                for record in records:
                    batch.append({
                        **record.value,
                        '_kafka_timestamp': record.timestamp,
                        '_kafka_partition': record.partition,
                        '_kafka_offset': record.offset
                    })
            
            if batch:
                df = pd.DataFrame(batch)
                logger.info(f"Consumed batch of {len(df)} records")
                return df
            
            return None
        except Exception as e:
            logger.error(f"Error consuming batch: {str(e)}")
            return None
    
    def stream_batches(self) -> Generator[pd.DataFrame, None, None]:
        """
        Generator for continuous streaming batches.
        
        Yields:
            DataFrame with each batch
        """
        self.running = True
        last_yield_time = datetime.now()
        batch = []
        
        try:
            while self.running:
                messages = self.consumer.poll(timeout_ms=1000, max_records=1)
                
                if messages:
                    for topic_partition, records in messages.items():
                        for record in records:
                            batch.append({
                                **record.value,
                                '_kafka_timestamp': record.timestamp,
                                '_kafka_partition': record.partition,
                                '_kafka_offset': record.offset
                            })
                
                # Yield batch if size reached or timeout exceeded
                should_yield = (
                    len(batch) >= self.batch_size or
                    (batch and (datetime.now() - last_yield_time).seconds >= self.batch_timeout)
                )
                
                if should_yield and batch:
                    df = pd.DataFrame(batch)
                    logger.info(f"Yielding batch of {len(df)} records")
                    yield df
                    batch = []
                    last_yield_time = datetime.now()
        
        except Exception as e:
            logger.error(f"Error in stream_batches: {str(e)}")
        finally:
            self.running = False
    
    def seek_to_earliest(self):
        """Reset consumer to earliest offset."""
        try:
            self.consumer.seekToBeginning()
            logger.info("Seeking to earliest offset")
        except Exception as e:
            logger.error(f"Error seeking to earliest: {str(e)}")
    
    def seek_to_latest(self):
        """Reset consumer to latest offset."""
        try:
            self.consumer.seekToEnd()
            logger.info("Seeking to latest offset")
        except Exception as e:
            logger.error(f"Error seeking to latest: {str(e)}")
    
    def get_consumer_lag(self) -> Dict[str, int]:
        """
        Get consumer lag for each partition.
        
        Returns:
            Dictionary with partition lag info
        """
        try:
            lag_info = {}
            for partition in self.consumer.partitions_for_topic(self.topic):
                tp = TopicPartition(self.topic, partition)
                self.consumer.assign([tp])
                
                # Get current position
                self.consumer.seek(tp, 0)
                self.consumer.seekToEnd(tp)
                last_offset = self.consumer.position(tp)
                
                # Get committed offset
                self.consumer.seek(tp, 0)
                current_offset = self.consumer.position(tp)
                
                lag = max(0, last_offset - current_offset)
                lag_info[f"partition_{partition}"] = lag
            
            return lag_info
        except Exception as e:
            logger.error(f"Error getting consumer lag: {str(e)}")
            return {}
    
    def stop(self):
        """Stop the consumer."""
        self.running = False
        logger.info("Consumer stopped")
    
    def close(self):
        """Close the consumer connection."""
        self.stop()
        if self.consumer:
            self.consumer.close()
            logger.info("Kafka consumer closed")
