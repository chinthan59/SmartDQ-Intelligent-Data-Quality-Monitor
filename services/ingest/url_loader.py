import pandas as pd

def load_url(url):
    try:
        return pd.read_csv(url)
    except:
        return pd.DataFrame()