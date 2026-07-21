import pandas as pd
def apply_fix(df, column, action):
    if action == "Drop Column":
        df.drop(columns=[column], inplace=True)
    elif action == "Drop Duplicates":
        df.drop_duplicates(inplace=True)
    elif action == "Impute Mean":
        df[column].fillna(df[column].mean(), inplace=True)
    elif action == "Impute Median":
        df[column].fillna(df[column].median(), inplace=True)
    elif action == "Impute Mode":
        df[column].fillna(df[column].mode().iloc[0], inplace=True)
    elif action == "Clip Outliers":
        q1, q3 = df[column].quantile([0.25, 0.75])
        iqr = q3 - q1
        df[column] = df[column].clip(q1 - 1.5*iqr, q3 + 1.5*iqr)
    elif action == "Remove Outlier Rows":
        q1, q3 = df[column].quantile([0.25, 0.75])
        iqr = q3 - q1
        lower, upper = q1 - 1.5*iqr, q3 + 1.5*iqr
        df = df[(df[column] >= lower) & (df[column] <= upper)]
    return df
