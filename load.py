import json
import sys
import time
from pymongo import MongoClient

client = MongoClient("mongodb://127.0.0.1:27018", serverSelectionTimeoutMS=5000)
db = client.rainforest_simple

if "--drop" in sys.argv:
    db.products.drop()
    db.reviews.drop()
elif db.products.count_documents({}) > 0:
    print("The data is already loaded. Run queries.py instead.")
    raise SystemExit

start = time.time()
if client.admin.command("hello").get("msg") == "isdbgrid":
    db.products.create_index([("_id", "hashed")])
    db.reviews.create_index([("customer_id", "hashed")])
    client.admin.command("enableSharding", "rainforest_simple")
    client.admin.command("shardCollection", "rainforest_simple.products", key={"_id": "hashed"})
    client.admin.command("shardCollection", "rainforest_simple.reviews", key={"customer_id": "hashed"})

with open("data/products.json", encoding="utf-8") as file:
    products = json.load(file)
db.products.insert_many(products, ordered=False)
del products

with open("data/reviews.json", encoding="utf-8") as file:
    reviews = json.load(file)
db.reviews.insert_many(reviews, ordered=False)
del reviews

db.products.create_index("group")
db.products.create_index("review_count")
db.reviews.create_index("product_id")
db.reviews.create_index("customer_id")
seconds = time.time() - start

example = db.products.find_one({"_id": "0738700797"})
summary = {
    "products_loaded": db.products.count_documents({}),
    "reviews_loaded": db.reviews.count_documents({}),
    "load_seconds": round(seconds, 3),
    "example_title": example["title"],
    "example_reviews": db.reviews.count_documents({"product_id": "0738700797"}),
}
with open("results/ingestion.json", "w", encoding="utf-8") as file:
    json.dump(summary, file, indent=2)

print(summary)
client.close()
