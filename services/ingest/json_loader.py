import pandas as pd
import json

def load_json(file_obj):
    data = json.load(file_obj)

    # If JSON is an object (dict), convert dict → list → DataFrame
    if isinstance(data, dict):
        # If it's a dict of lists → DataFrame directly
        try:
            return pd.DataFrame(data)
        except:
            # Otherwise wrap dict as a single row
            return pd.DataFrame([data])

    # If JSON is a list → DataFrame
    if isinstance(data, list):
        return pd.DataFrame(data)

    return pd.DataFrame()
