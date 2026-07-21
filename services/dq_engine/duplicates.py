def run(df, subset=None):
    dup = df.duplicated(subset=subset).sum()
    pct = dup / len(df) * 100
    status = "pass" if dup == 0 else "fail"
    score = max(0, 100 - pct*2)
    return {"name": "Duplicates", "score": round(score,2), "failed_columns": [], "status": status}
