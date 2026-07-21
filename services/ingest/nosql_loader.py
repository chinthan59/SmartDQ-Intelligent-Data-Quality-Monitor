import pandas as pd
from pymongo import MongoClient

def load_mongo(uri, db, collection):
    client = MongoClient(uri)
    coll = client[db][collection]
    data = list(coll.find({}, {"_id": 0}))
    return pd.DataFrame(data)   # FIXED
