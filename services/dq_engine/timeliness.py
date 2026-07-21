import pandas as pd
from datetime import datetime
def run(df, timestamp_cols=None, max_age_days=30):
    now = datetime.utcnow()
    failed = []
    for col in (timestamp_cols or []):
        if col in df.columns:
            ser = pd.to_datetime(df[col], errors='coerce')
            if ser.isna().all(): continue
            latest = ser.max()
            if (now - latest).days > max_age_days:
                failed.append(col)
    score = max(0, 100 - len(failed)*10)
    return {"name": "Timeliness", "score": round(score,2), "failed_columns": failed}
