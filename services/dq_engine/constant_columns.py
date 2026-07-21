def run(df):
    failed = [c for c in df.columns if df[c].nunique(dropna=False) <= 1]
    score = max(0, 100 - len(failed)*10)
    return {"name": "Constant Columns", "score": round(score,2), "failed_columns": failed}
