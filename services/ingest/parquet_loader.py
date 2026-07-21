import pandas as pd

def load_parquet(file_obj):
    return pd.read_parquet(file_obj)
