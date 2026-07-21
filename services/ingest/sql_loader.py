import pandas as pd
from sqlalchemy import create_engine
def load_sql(uri: str, query: str) -> pd.DataFrame:
    engine = create_engine(uri)
    with engine.connect() as conn:
        return pd.read_sql(query, conn)
