from . import completeness, duplicates, validity, timeliness, anomaly, constant_columns
def run_all(df):
    checks = []
    for module in [completeness, duplicates, validity, timeliness, anomaly, constant_columns]:
        res = module.run(df)
        checks.append(res)
    overall = round(sum(c['score'] for c in checks) / len(checks), 2)
    return {"overall_score": overall, "checks": checks}
