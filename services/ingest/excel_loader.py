import pandas as pd

def load_excel(file_obj, sheet_name=None):
    """
    Load Excel (.xls/.xlsx) from Streamlit UploadedFile object.
    """
    try:
        # Most Excel files
        return pd.read_excel(file_obj, sheet_name=sheet_name, engine="openpyxl")
    except:
        # Try without specifying engine
        file_obj.seek(0)
        return pd.read_excel(file_obj, sheet_name=sheet_name)
