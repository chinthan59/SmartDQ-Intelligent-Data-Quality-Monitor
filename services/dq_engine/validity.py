def run(df, regex_map=None, ranges=None):
    issues = []
    for col, pattern in (regex_map or {}).items():
        invalid = (~df[col].astype(str).str.match(pattern, na=False)).sum()
        if invalid > 0:
            issues.append(col)
    score = max(0, 100 - len(issues)*10)
    return {"name": "Validity", "score": round(score,2), "failed_columns": issues}
