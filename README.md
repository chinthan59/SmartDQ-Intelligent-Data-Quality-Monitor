# SmartDQ - Ingestion Backend & Real-Time Streaming

This project is the complete, production-ready ingestion backend for SmartDQ, featuring both batch and real-time streaming capabilities with Kafka.

## Features Included

- **Real-Time Processing**: Process 100s to 1000s of records per second with configurable batch sizes.
- **Batch Processing**: CSV and Excel ingestion via file upload.
- **Database Integration**: RDBMS (SQLite included) and MongoDB (stubbed) ingestion.
- **Data Quality Engine**: Analyzes completeness, validity, timeliness, anomalies, duplicates, and schema compliance.
- **Live Monitoring**: Includes a real-time Streamlit dashboard.

## Requirements

- Python 3.9+
- Docker & Docker Compose (for Kafka)

## Quick Start (Real-Time Kafka Setup)

1. **Start the Kafka Environment**:
   ```bash
   docker-compose up -d
   ```

2. **Create and activate a virtual environment**:
   ```bash
   python -m venv venv
   # On Windows:
   venv\Scripts\activate
   # On macOS/Linux:
   source venv/bin/activate
   ```

3. **Install Dependencies**:
   ```bash
   pip install -r requirements.txt
   ```

4. **Run the Producer Demo**:
   Send sample data to Kafka.
   ```bash
   python demo_kafka.py
   ```

5. **Run the Streamlit Dashboard**:
   Monitor the stream and data quality in real-time.
   ```bash
   streamlit run stream_app.py
   ```
   Open [http://localhost:8501](http://localhost:8501) in your browser.

## Quick Start (FastAPI Batch Ingestion)

If you only need the batch ingestion endpoints:

1. Follow steps 2 and 3 above to set up the environment.
2. Run the FastAPI app:
   ```bash
   uvicorn main_app:app --reload --host 0.0.0.0 --port 8000
   ```
3. Open [http://localhost:8000/docs](http://localhost:8000/docs) to try the endpoints.

## Documentation

Extensive documentation for architecture, integration, quick references, and troubleshooting has been moved to the `docs/` directory. Check `docs/INDEX.md` for a master navigation hub.

## Important Links
- **Real-time UI**: http://localhost:8501
- **FastAPI Swagger**: http://localhost:8000/docs
- **Kafka Monitor**: http://localhost:8080
