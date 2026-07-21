import pandas as pd

def load_csv(file_obj, sep=","):
    return pd.read_csv(file_obj, sep=sep)
