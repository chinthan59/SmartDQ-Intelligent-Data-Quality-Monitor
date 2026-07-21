import pandas as pd
def run(df: pd.DataFrame, threshold=50.0):
    missing_pct = df.isnull().mean() * 100
    failed_cols = [col for col, pct in missing_pct.items() if pct > threshold]
    score = max(0, 100 - missing_pct.mean())
    return {"name": "Completeness", "score": round(score,2), "failed_columns": failed_cols}
