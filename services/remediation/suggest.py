def suggest(df, dq_report):
    suggestions = []
    for chk in dq_report['checks']:
        for col in chk.get('failed_columns', []):
            options = []
            if chk['name'] == 'Completeness':
                options = ["Impute Mean", "Impute Median", "Impute Mode", "Drop Column"]
            elif chk['name'] == 'Duplicates':
                options = ["Drop Duplicates"]
            elif chk['name'] == 'Validity':
                options = ["Replace Invalid with Mode", "Drop Column"]
            elif chk['name'] == 'Anomaly':
                options = ["Clip Outliers", "Remove Outlier Rows"]
            elif chk['name'] == 'Constant Columns':
                options = ["Drop Column"]
            suggestions.append({"column": col, "options": options})
    return suggestions
