from .csv_loader import load_csv
from .excel_loader import load_excel
from .json_loader import load_json
from .sql_loader import load_sql
from .nosql_loader import load_mongo
from .url_loader import load_url
from .parquet_loader import load_parquet
from .xml_loader import load_xml

def load_data(source, **kwargs):
    """
    Universal ingestion manager.
    Works with Streamlit UploadedFile objects OR URLs OR DB connections.
    """

    # --------------------------------------------
    # CASE 1: Streamlit UploadedFile object
    # --------------------------------------------
    if hasattr(source, "read"):
        filename = source.name.lower()

        if filename.endswith(".csv") or filename.endswith(".txt"):
            return load_csv(source)

        if filename.endswith(".xlsx") or filename.endswith(".xls"):
            return load_excel(source)

        if filename.endswith(".json"):
            return load_json(source)

        if filename.endswith(".parquet"):
            return load_parquet(source)

        if filename.endswith(".xml"):
            return load_xml(source)

        return "Unsupported uploaded file type."

    # --------------------------------------------
    # CASE 2: URL ingest
    # --------------------------------------------
    if isinstance(source, str) and source.startswith("http"):
        return load_url(source)

    # --------------------------------------------
    # CASE 3: SQL database
    # --------------------------------------------
    if kwargs.get("type") == "sql":
        return load_sql(kwargs["uri"], kwargs["query"])

    # --------------------------------------------
    # CASE 4: MongoDB
    # --------------------------------------------
    if kwargs.get("type") == "mongo":
        return load_mongo(kwargs["uri"], kwargs["db"], kwargs["collection"])

    return "Unsupported data source."
