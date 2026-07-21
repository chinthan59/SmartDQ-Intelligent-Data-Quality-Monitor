import pandas as pd
import xml.etree.ElementTree as ET

def load_xml(file_obj):
    tree = ET.parse(file_obj)
    root = tree.getroot()

    rows = []
    for child in root:
        rows.append({elem.tag: elem.text for elem in child})

    return pd.DataFrame(rows)  # FIXED
