from sklearn.ensemble import IsolationForest
def run(df, contamination=0.01):
    num_cols = df.select_dtypes(include='number').columns
    if len(num_cols) == 0: 
        return {"name":"Anomaly","score":100,"failed_columns":[]}
    model = IsolationForest(contamination=contamination, random_state=42)
    preds = model.fit_predict(df[num_cols].fillna(0))
    anomalies = (preds == -1).sum()
    pct = anomalies / len(df) * 100
    score = max(0, 100 - pct*2)
    return {"name": "Anomaly", "score": round(score,2), "failed_columns": []}
