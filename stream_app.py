import streamlit as st
import pandas as pd
from datetime import datetime
import threading
import time
from services.ingest.kafka_stream_consumer import KafkaStreamConsumer
from services.ingest.kafka_producer import KafkaDataProducer
from services.dq_engine.realtime_processor import RealtimeDQProcessor
import plotly.graph_objects as go
import plotly.express as px

# Page config
st.set_page_config(
    page_title="SmartDQ – Real-Time Stream",
    page_icon="⚡",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Custom CSS
st.markdown("""
    <style>
        .stream-container {
            background: linear-gradient(135deg, #1a1a2e 0%, #16213e 100%);
            border-radius: 12px;
            padding: 2rem;
            border: 1px solid #0f3460;
        }
        .metric-badge {
            background: #0f3460;
            border-left: 4px solid #00d4aa;
            padding: 1rem;
            border-radius: 8px;
            margin: 0.5rem 0;
        }
        .status-live {
            color: #00ff41;
            font-weight: bold;
            animation: pulse 1s infinite;
        }
        @keyframes pulse {
            0%, 100% { opacity: 1; }
            50% { opacity: 0.5; }
        }
    </style>
""", unsafe_allow_html=True)

# Initialize session state
if 'consumer' not in st.session_state:
    st.session_state.consumer = None
if 'processor' not in st.session_state:
    st.session_state.processor = None
if 'stream_active' not in st.session_state:
    st.session_state.stream_active = False
if 'metrics_buffer' not in st.session_state:
    st.session_state.metrics_buffer = []

st.title("⚡ Real-Time Data Quality Stream")

# Sidebar configuration
with st.sidebar:
    st.header("Kafka Configuration")
    
    kafka_host = st.text_input("Kafka Host", value="localhost")
    kafka_port = st.number_input("Kafka Port", value=9092, min_value=1)
    kafka_topic = st.text_input("Topic Name", value="smartdq_stream")
    
    col1, col2 = st.columns(2)
    with col1:
        batch_size = st.number_input("Batch Size", value=50, min_value=1)
    with col2:
        batch_timeout = st.number_input("Timeout (sec)", value=10, min_value=1)
    
    st.divider()
    
    # Control buttons
    col1, col2 = st.columns(2)
    
    with col1:
        if st.button("▶️ Start Stream", key="start_btn", use_container_width=True):
            try:
                bootstrap_server = f"{kafka_host}:{kafka_port}"
                st.session_state.consumer = KafkaStreamConsumer(
                    topic=kafka_topic,
                    bootstrap_servers=bootstrap_server,
                    batch_size=batch_size,
                    batch_timeout_seconds=batch_timeout
                )
                st.session_state.processor = RealtimeDQProcessor(window_size=1000)
                st.session_state.stream_active = True
                st.session_state.metrics_buffer = []
                st.success("✓ Stream started!")
                st.rerun()
            except Exception as e:
                st.error(f"Error: {str(e)}")
    
    with col2:
        if st.button("⏹️ Stop Stream", key="stop_btn", use_container_width=True):
            if st.session_state.consumer:
                st.session_state.consumer.close()
            st.session_state.stream_active = False
            st.session_state.consumer = None
            st.success("✓ Stream stopped!")

# Main content area
if st.session_state.stream_active and st.session_state.consumer:
    
    # Status row
    col1, col2, col3, col4 = st.columns(4)
    with col1:
        st.markdown("""
            <div class="metric-badge">
                <p style="margin: 0; color: #ffffff; font-size: 0.9rem;">STATUS</p>
                <p class="status-live" style="margin: 0; font-size: 1.3rem;">● LIVE</p>
            </div>
        """, unsafe_allow_html=True)
    
    with col2:
        st.metric("Kafka Broker", f"{kafka_host}:{kafka_port}")
    
    with col3:
        st.metric("Topic", kafka_topic)
    
    with col4:
        st.metric("Batch Size", batch_size)
    
    st.divider()
    
    # Real-time data and metrics display
    placeholder_metrics = st.container()
    placeholder_data = st.container()
    
    # Start streaming in a separate thread
    stream_thread_active = st.session_state.stream_active
    batch_count = 0
    total_records = 0
    
    # Placeholder for continuous updates
    status_text = st.empty()
    col1, col2, col3 = st.columns(3)
    metric1 = col1.empty()
    metric2 = col2.empty()
    metric3 = col3.empty()
    
    data_table = st.empty()
    charts_container = st.container()
    
    # Main streaming loop
    try:
        while st.session_state.stream_active and st.session_state.consumer:
            # Consume batch
            df_batch = st.session_state.consumer.consume_batch(timeout_ms=5000)
            
            if df_batch is not None:
                batch_count += 1
                total_records += len(df_batch)
                
                # Process batch
                metrics = st.session_state.processor.process_batch(df_batch)
                st.session_state.metrics_buffer.append(metrics)
                
                # Keep only last 100 metrics
                if len(st.session_state.metrics_buffer) > 100:
                    st.session_state.metrics_buffer = st.session_state.metrics_buffer[-100:]
                
                # Update display
                with metric1:
                    st.metric("📊 Batches", batch_count)
                
                with metric2:
                    st.metric("📈 Total Records", total_records)
                
                with metric3:
                    anomaly_count = sum(len(m['anomalies']) for m in st.session_state.metrics_buffer)
                    st.metric("⚠️ Anomalies", anomaly_count)
                
                # Show current batch
                with data_table:
                    st.subheader("📥 Latest Batch")
                    display_cols = [c for c in df_batch.columns if not c.startswith('_kafka_')]
                    st.dataframe(df_batch[display_cols].head(10), use_container_width=True)
                
                # Show quality metrics
                with charts_container:
                    st.subheader("📊 Quality Metrics")
                    
                    col1, col2, col3 = st.columns(3)
                    
                    with col1:
                        st.write("**Completeness**")
                        completeness = metrics['completeness']
                        if completeness:
                            for col_name, stats in completeness.items():
                                st.write(f"- {col_name}: {100-stats['missing_percent']:.1f}% complete")
                    
                    with col2:
                        st.write("**Schema Compliance**")
                        schema = metrics['schema_issues']
                        st.write(f"Compliant: {schema.get('compliant', False)}")
                        st.write(f"Columns Validated: {schema.get('columns_validated', 0)}")
                    
                    with col3:
                        st.write("**Duplicates**")
                        dups = metrics['duplicates']
                        st.write(f"Duplicates: {dups.get('total_duplicates', 0)}")
                        st.write(f"Duplicate %: {dups.get('duplicate_percent', 0):.2f}%")
                
                # Refresh every 5 seconds
                time.sleep(2)
                st.rerun()
            else:
                status_text.info("Waiting for data from Kafka topic...")
                time.sleep(1)
    
    except Exception as e:
        st.error(f"Stream error: {str(e)}")
        st.session_state.stream_active = False

else:
    # Initial state
    st.info("👈 Configure Kafka settings in the sidebar and click 'Start Stream' to begin real-time data quality monitoring.")
    
    col1, col2 = st.columns(2)
    
    with col1:
        st.subheader("📋 How it works:")
        st.markdown("""
        1. **Configure** Kafka broker settings
        2. **Start Stream** to connect to Kafka topic
        3. **Monitor** real-time data quality metrics
        4. **Detect** anomalies and schema issues
        5. **Track** completeness and duplicates
        """)
    
    with col2:
        st.subheader("✨ Features:")
        st.markdown("""
        - 🔄 Real-time batch processing
        - 📊 Live quality metrics
        - 🎯 Anomaly detection
        - ✓ Schema validation
        - 📈 Historical tracking
        - ⚠️ Issue alerts
        """)
