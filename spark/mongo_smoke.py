import os
import pymongo

client = pymongo.MongoClient(os.environ["MONGO_URI"], serverSelectionTimeoutMS=5000)
col = client["smoke_db"]["t"]
col.insert_one({"x": 1})
print("COUNT =", col.count_documents({}))
client.drop_database("smoke_db")
print("pymongo", pymongo.version)
