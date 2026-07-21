import pandas as pd
import logging
from typing import Dict, List, Any, Tuple
from datetime import datetime
from collections import deque

logger = logging.getLogger(__name__)

class RealtimeDQProcessor:
    """Real-time data quality processor for streaming data."""
    
    def __init__(self, window_size: int = 1000, retention_hours: int = 24):
        """
        Initialize real-time DQ processor.
        
        Args:
            window_size: Number of records to maintain in memory
            retention_hours: How long to keep historical metrics
        """
        self.window_size = window_size
        self.retention_hours = retention_hours
        self.record_buffer = deque(maxlen=window_size)
        self.metrics_history = deque()
        self.schema = None
        self.anomalies = []
        self.start_time = datetime.now()
    
    def process_batch(self, df: pd.DataFrame) -> Dict[str, Any]:
        """
        Process a batch of records for data quality.
        
        Args:
            df: DataFrame to process
            
        Returns:
            Dictionary containing quality metrics
        """
        try:
            # Initialize schema on first batch
            if self.schema is None:
                self.schema = df.dtypes.to_dict()
            
            metrics = {
                'timestamp': datetime.now(),
                'batch_size': len(df),
                'completeness': self._calculate_completeness(df),
                'validity': self._calculate_validity(df),
                'timeliness': self._calculate_timeliness(df),
                'anomalies': self._detect_anomalies(df),
                'duplicates': self._calculate_duplicates(df),
                'schema_issues': self._check_schema_compliance(df)
            }
            
            # Add records to buffer
            for _, row in df.iterrows():
                self.record_buffer.append(row.to_dict())
            
            # Store metrics history
            self.metrics_history.append(metrics)
            
            logger.info(f"Processed batch: {len(df)} records")
            return metrics
        
        except Exception as e:
            logger.error(f"Error processing batch: {str(e)}")
            return self._empty_metrics()
    
    def _calculate_completeness(self, df: pd.DataFrame) -> Dict[str, float]:
        """Calculate completeness metrics."""
        completeness = {}
        for col in df.columns:
            if not col.startswith('_kafka_'):
                null_count = df[col].isna().sum()
                completeness[col] = {
                    'missing_count': int(null_count),
                    'missing_percent': float((null_count / len(df) * 100) if len(df) > 0 else 0),
                    'valid_count': int(len(df) - null_count)
                }
        return completeness
    
    def _calculate_validity(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Calculate validity metrics."""
        validity = {
            'total_records': len(df),
            'valid_records': 0,
            'invalid_records': 0,
            'issue_details': []
        }
        
        try:
            # Check data types
            for col in df.columns:
                if not col.startswith('_kafka_'):
                    if self.schema and col in self.schema:
                        expected_type = self.schema[col]
                        actual_type = df[col].dtype
                        if str(actual_type) != str(expected_type):
                            validity['issue_details'].append({
                                'column': col,
                                'issue': 'type_mismatch',
                                'expected': str(expected_type),
                                'actual': str(actual_type)
                            })
        except Exception as e:
            logger.error(f"Error calculating validity: {str(e)}")
        
        return validity
    
    def _calculate_timeliness(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Calculate timeliness metrics."""
        timeliness = {
            'timestamp_field_exists': '_kafka_timestamp' in df.columns,
            'records_with_timestamps': 0,
            'avg_latency_ms': 0
        }
        
        try:
            if '_kafka_timestamp' in df.columns:
                now = datetime.now().timestamp() * 1000
                timestamps = pd.to_datetime(df['_kafka_timestamp'], unit='ms')
                latencies = (now - timestamps.astype(int)).values
                timeliness['records_with_timestamps'] = int((latencies >= 0).sum())
                timeliness['avg_latency_ms'] = float(max(0, latencies[latencies >= 0].mean()) if len(latencies) > 0 else 0)
        except Exception as e:
            logger.error(f"Error calculating timeliness: {str(e)}")
        
        return timeliness
    
    def _detect_anomalies(self, df: pd.DataFrame) -> List[Dict[str, Any]]:
        """Detect anomalies in the data."""
        anomalies = []
        
        try:
            for col in df.select_dtypes(include=['number']).columns:
                if not col.startswith('_kafka_'):
                    values = df[col].dropna()
                    if len(values) > 0:
                        mean = values.mean()
                        std = values.std()
                        
                        # Z-score based anomaly detection
                        if std > 0:
                            z_scores = abs((values - mean) / std)
                            anomaly_indices = (z_scores > 3).sum()
                            
                            if anomaly_indices > 0:
                                anomalies.append({
                                    'column': col,
                                    'anomaly_count': int(anomaly_indices),
                                    'anomaly_percent': float(anomaly_indices / len(df) * 100),
                                    'mean': float(mean),
                                    'std': float(std)
                                })
        except Exception as e:
            logger.error(f"Error detecting anomalies: {str(e)}")
        
        return anomalies
    
    def _calculate_duplicates(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Calculate duplicate metrics."""
        try:
            duplicate_count = df.duplicated().sum()
            return {
                'total_duplicates': int(duplicate_count),
                'duplicate_percent': float((duplicate_count / len(df) * 100) if len(df) > 0 else 0)
            }
        except Exception as e:
            logger.error(f"Error calculating duplicates: {str(e)}")
            return {'total_duplicates': 0, 'duplicate_percent': 0}
    
    def _check_schema_compliance(self, df: pd.DataFrame) -> Dict[str, Any]:
        """Check if data matches expected schema."""
        if not self.schema:
            return {'compliant': True, 'issues': []}
        
        issues = []
        for col, expected_type in self.schema.items():
            if col not in df.columns:
                issues.append(f"Missing column: {col}")
            elif str(df[col].dtype) != str(expected_type):
                issues.append(f"Type mismatch in {col}: expected {expected_type}, got {df[col].dtype}")
        
        return {
            'compliant': len(issues) == 0,
            'issues': issues,
            'columns_validated': len([c for c in self.schema.keys() if c in df.columns])
        }
    
    def get_aggregated_metrics(self) -> Dict[str, Any]:
        """Get aggregated metrics from all processed batches."""
        if not self.metrics_history:
            return self._empty_metrics()
        
        try:
            total_records = sum(m['batch_size'] for m in self.metrics_history)
            total_anomalies = sum(len(m['anomalies']) for m in self.metrics_history)
            
            return {
                'total_records_processed': total_records,
                'batches_processed': len(self.metrics_history),
                'avg_batch_size': total_records / len(self.metrics_history) if self.metrics_history else 0,
                'total_anomalies_detected': total_anomalies,
                'uptime_seconds': (datetime.now() - self.start_time).total_seconds(),
                'buffer_size': len(self.record_buffer)
            }
        except Exception as e:
            logger.error(f"Error aggregating metrics: {str(e)}")
            return self._empty_metrics()
    
    def get_recent_metrics(self, limit: int = 10) -> List[Dict[str, Any]]:
        """Get recent metrics."""
        return list(self.metrics_history)[-limit:]
    
    def _empty_metrics(self) -> Dict[str, Any]:
        """Return empty metrics dictionary."""
        return {
            'timestamp': datetime.now(),
            'batch_size': 0,
            'completeness': {},
            'validity': {},
            'timeliness': {},
            'anomalies': [],
            'duplicates': {},
            'schema_issues': {}
        }
