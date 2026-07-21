#!/usr/bin/env python
"""
Quick examples for sending real-time data to Kafka
Copy and modify these for your use case
"""

import time
import random
from datetime import datetime
from services.ingest.kafka_producer import KafkaDataProducer

# ============================================================================
# Example 1: Send Single Record
# ============================================================================
def example_single_record():
    """Send one record to Kafka"""
    print("=" * 60)
    print("Example 1: Single Record")
    print("=" * 60)
    
    producer = KafkaDataProducer(topic="smartdq_stream")
    
    record = {
        'id': 1,
        'customer_name': 'John Doe',
        'amount': 99.99,
        'status': 'active',
        'timestamp': datetime.now().isoformat()
    }
    
    success = producer.send_record(record)
    print(f"Sent: {'✓' if success else '✗'}")
    
    producer.close()

# ============================================================================
# Example 2: Send Batch of Records
# ============================================================================
def example_batch_records():
    """Send multiple records at once"""
    print("\n" + "=" * 60)
    print("Example 2: Batch Records")
    print("=" * 60)
    
    producer = KafkaDataProducer(topic="smartdq_stream")
    
    records = [
        {'id': 1, 'name': 'Alice', 'amount': 100},
        {'id': 2, 'name': 'Bob', 'amount': 200},
        {'id': 3, 'name': 'Charlie', 'amount': 150},
    ]
    
    sent = producer.send_batch(records, key_field='id')
    print(f"Sent {sent}/{len(records)} records ✓")
    
    producer.close()

# ============================================================================
# Example 3: Continuous Stream (Stop with Ctrl+C)
# ============================================================================
def example_continuous_stream():
    """Send records continuously"""
    print("\n" + "=" * 60)
    print("Example 3: Continuous Stream")
    print("=" * 60)
    print("Press Ctrl+C to stop\n")
    
    producer = KafkaDataProducer(topic="smartdq_stream")
    
    try:
        count = 0
        while True:
            record = {
                'record_num': count + 1,
                'value': random.uniform(0, 1000),
                'category': random.choice(['A', 'B', 'C']),
                'timestamp': datetime.now().isoformat()
            }
            
            producer.send_record(record)
            print(f"✓ Sent record {count + 1}")
            
            count += 1
            time.sleep(1)  # 1 second interval
    
    except KeyboardInterrupt:
        print(f"\n✓ Sent {count} records total")
    
    finally:
        producer.close()

# ============================================================================
# Example 4: Sensor Data Stream
# ============================================================================
def example_sensor_data():
    """Simulate IoT sensor data"""
    print("\n" + "=" * 60)
    print("Example 4: Sensor Data Stream")
    print("=" * 60)
    print("Press Ctrl+C to stop\n")
    
    producer = KafkaDataProducer(topic="smartdq_stream")
    
    try:
        for i in range(50):
            # Simulate 5 sensors
            sensor_id = i % 5 + 1
            
            record = {
                'sensor_id': sensor_id,
                'temperature': 20 + random.gauss(0, 3),
                'humidity': 60 + random.gauss(0, 10),
                'pressure': 1013 + random.gauss(0, 5),
                'timestamp': datetime.now().isoformat()
            }
            
            producer.send_record(record)
            print(f"✓ Sensor {sensor_id}: T={record['temperature']:.1f}°C, H={record['humidity']:.1f}%")
            
            time.sleep(0.5)
    
    except KeyboardInterrupt:
        print("\nStopped")
    
    finally:
        producer.close()

# ============================================================================
# Example 5: E-Commerce Orders
# ============================================================================
def example_ecommerce_orders():
    """Stream e-commerce orders"""
    print("\n" + "=" * 60)
    print("Example 5: E-Commerce Orders")
    print("=" * 60)
    print("Press Ctrl+C to stop\n")
    
    producer = KafkaDataProducer(topic="smartdq_stream")
    
    products = ['Laptop', 'Mouse', 'Keyboard', 'Monitor', 'Headset']
    
    try:
        order_id = 10000
        while True:
            order = {
                'order_id': order_id,
                'customer_id': random.randint(1, 100),
                'product': random.choice(products),
                'quantity': random.randint(1, 5),
                'price': round(random.uniform(10, 1000), 2),
                'status': random.choice(['pending', 'confirmed', 'shipped']),
                'timestamp': datetime.now().isoformat()
            }
            
            producer.send_record(order)
            print(f"✓ Order {order_id}: {order['product']} x{order['quantity']} - ${order['price']}")
            
            order_id += 1
            time.sleep(random.uniform(1, 3))
    
    except KeyboardInterrupt:
        print(f"\nProcessed {order_id - 10000} orders")
    
    finally:
        producer.close()

# ============================================================================
# Example 6: User Activity Log
# ============================================================================
def example_user_activity():
    """Stream user activity logs"""
    print("\n" + "=" * 60)
    print("Example 6: User Activity Log")
    print("=" * 60)
    print("Press Ctrl+C to stop\n")
    
    producer = KafkaDataProducer(topic="smartdq_stream")
    
    actions = ['login', 'logout', 'view_product', 'add_to_cart', 'checkout', 'search']
    
    try:
        activity_id = 0
        while True:
            activity = {
                'activity_id': activity_id,
                'user_id': random.randint(1, 50),
                'action': random.choice(actions),
                'page': random.choice(['home', 'product', 'cart', 'checkout']),
                'duration_seconds': random.randint(5, 300),
                'timestamp': datetime.now().isoformat()
            }
            
            producer.send_record(activity)
            print(f"✓ User {activity['user_id']}: {activity['action']} on {activity['page']}")
            
            activity_id += 1
            time.sleep(random.uniform(0.5, 2))
    
    except KeyboardInterrupt:
        print(f"\nLogged {activity_id} activities")
    
    finally:
        producer.close()

# ============================================================================
# Example 7: Financial Transactions
# ============================================================================
def example_financial_transactions():
    """Stream financial transaction data"""
    print("\n" + "=" * 60)
    print("Example 7: Financial Transactions")
    print("=" * 60)
    print("Press Ctrl+C to stop\n")
    
    producer = KafkaDataProducer(topic="smartdq_stream")
    
    transaction_types = ['debit', 'credit', 'transfer', 'withdrawal', 'deposit']
    
    try:
        txn_id = 1000000
        while True:
            transaction = {
                'transaction_id': txn_id,
                'account_id': random.randint(1, 1000),
                'type': random.choice(transaction_types),
                'amount': round(random.uniform(10, 10000), 2),
                'balance_after': round(random.uniform(100, 100000), 2),
                'timestamp': datetime.now().isoformat()
            }
            
            producer.send_record(transaction)
            print(f"✓ TXN {txn_id}: {transaction['type'].upper()} - ${transaction['amount']}")
            
            txn_id += 1
            time.sleep(random.uniform(0.5, 1.5))
    
    except KeyboardInterrupt:
        print(f"\nProcessed {txn_id - 1000000} transactions")
    
    finally:
        producer.close()

# ============================================================================
# Example 8: Quality Control Data (with anomalies)
# ============================================================================
def example_quality_control():
    """Stream manufacturing quality control data"""
    print("\n" + "=" * 60)
    print("Example 8: Quality Control Data")
    print("=" * 60)
    print("Press Ctrl+C to stop\n")
    
    producer = KafkaDataProducer(topic="smartdq_stream")
    
    try:
        record_num = 0
        while True:
            # 95% good data, 5% anomalies
            is_anomaly = random.random() < 0.05
            
            if is_anomaly:
                # Anomaly: extreme values
                dimension1 = random.uniform(50, 100)  # Out of normal range
                dimension2 = random.uniform(50, 100)
            else:
                # Normal data
                dimension1 = 10 + random.gauss(0, 1)
                dimension2 = 20 + random.gauss(0, 2)
            
            record = {
                'batch_id': record_num,
                'dimension1': round(dimension1, 2),
                'dimension2': round(dimension2, 2),
                'weight': round(100 + random.gauss(0, 5), 2),
                'is_defective': is_anomaly,
                'timestamp': datetime.now().isoformat()
            }
            
            marker = "⚠️ ANOMALY" if is_anomaly else "✓"
            producer.send_record(record)
            print(f"{marker} Batch {record_num}: D1={dimension1:.2f}, D2={dimension2:.2f}")
            
            record_num += 1
            time.sleep(0.5)
    
    except KeyboardInterrupt:
        print(f"\nProcessed {record_num} batches")
    
    finally:
        producer.close()

# ============================================================================
# Example 9: Time Series Data
# ============================================================================
def example_time_series():
    """Stream time series metric data"""
    print("\n" + "=" * 60)
    print("Example 9: Time Series Metrics")
    print("=" * 60)
    print("Press Ctrl+C to stop\n")
    
    producer = KafkaDataProducer(topic="smartdq_stream")
    
    try:
        timestamp_val = 0
        trend = 50
        
        while True:
            # Create trending data
            trend += random.gauss(0, 2)
            value = trend + random.gauss(0, 3)
            
            record = {
                'timestamp': timestamp_val,
                'value': round(value, 2),
                'moving_avg': round(trend, 2),
                'cpu_usage': round(random.uniform(0, 100), 1),
                'memory_usage': round(random.uniform(0, 100), 1)
            }
            
            producer.send_record(record)
            print(f"✓ T={timestamp_val}: Value={value:.2f}, CPU={record['cpu_usage']}%, Mem={record['memory_usage']}%")
            
            timestamp_val += 1
            time.sleep(0.5)
    
    except KeyboardInterrupt:
        print(f"\nCollected {timestamp_val} measurements")
    
    finally:
        producer.close()

# ============================================================================
# Example 10: Mixed Data with Null Values (Test Data Quality)
# ============================================================================
def example_data_quality_test():
    """Stream data with quality issues for testing"""
    print("\n" + "=" * 60)
    print("Example 10: Data Quality Test")
    print("=" * 60)
    print("Press Ctrl+C to stop\n")
    
    producer = KafkaDataProducer(topic="smartdq_stream")
    
    try:
        count = 0
        while True:
            # Create records with quality issues
            has_null = random.random() < 0.1  # 10% null values
            is_duplicate = count > 0 and random.random() < 0.05  # 5% duplicates
            is_anomaly = random.random() < 0.05  # 5% anomalies
            
            record = {
                'record_id': count if not is_duplicate else count - 1,
                'name': None if has_null else f"Record_{count}",
                'value': random.uniform(50000, 60000) if is_anomaly else random.uniform(0, 1000),
                'category': random.choice(['A', 'B', 'C', None]) if has_null else random.choice(['A', 'B', 'C']),
                'timestamp': datetime.now().isoformat()
            }
            
            issues = []
            if has_null:
                issues.append("NULL")
            if is_duplicate:
                issues.append("DUP")
            if is_anomaly:
                issues.append("ANOMALY")
            
            marker = f"⚠️ {','.join(issues)}" if issues else "✓"
            producer.send_record(record)
            print(f"{marker} Record {count}: Value={record['value']:.2f}")
            
            count += 1
            time.sleep(0.5)
    
    except KeyboardInterrupt:
        print(f"\nSent {count} records with quality issues")
    
    finally:
        producer.close()

# ============================================================================
# Main Menu
# ============================================================================
if __name__ == "__main__":
    print("""
╔════════════════════════════════════════════════════════════════╗
║     SmartDQ Real-Time Input Examples                          ║
║     Choose an example to run                                   ║
╚════════════════════════════════════════════════════════════════╝

1. Single Record
2. Batch Records
3. Continuous Stream
4. Sensor Data
5. E-Commerce Orders
6. User Activity
7. Financial Transactions
8. Quality Control (with anomalies)
9. Time Series Metrics
10. Data Quality Test (nulls, duplicates, anomalies)

0. Exit

    """)
    
    choice = input("Enter choice (0-10): ").strip()
    
    examples = {
        '1': example_single_record,
        '2': example_batch_records,
        '3': example_continuous_stream,
        '4': example_sensor_data,
        '5': example_ecommerce_orders,
        '6': example_user_activity,
        '7': example_financial_transactions,
        '8': example_quality_control,
        '9': example_time_series,
        '10': example_data_quality_test,
    }
    
    if choice in examples:
        try:
            examples[choice]()
        except Exception as e:
            print(f"Error: {e}")
    elif choice != '0':
        print("Invalid choice")
