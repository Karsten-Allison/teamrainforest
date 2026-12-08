import gzip
import json
import os
import sys
import time
from datetime import datetime

if "sample" in sys.argv or not os.path.exists("data/amazon-meta.txt.gz"):
    with open("data/sample.txt", encoding="utf-8", errors="replace") as file:
        text = file.read()
else:
    with gzip.open("data/amazon-meta.txt.gz", "rt", encoding="utf-8", errors="replace") as file:
        text = file.read()

start = time.time()
text = text.replace("\x85", " ")
blocks = text.strip().split("\n\n")
del text

products = []
reviews = []
duplicates = 0

for block in blocks:
    product = {
        "_id": "", "title": "Discontinued product", "group": "Unknown",
        "salesrank": None, "avg_rating": None,
        "similar": [], "categories": []
    }
    seen = set()

    for line in block.split("\n"):
        line = line.strip()
        if line == "":
            continue

        if line.startswith("ASIN:"):
            product["_id"] = line.split(":", 1)[1].strip()
        elif line.startswith("title:"):
            product["title"] = line.split(":", 1)[1].strip()
        elif line.startswith("group:"):
            product["group"] = line.split(":", 1)[1].strip()
        elif line.startswith("salesrank:"):
            try:
                rank = int(line.split(":", 1)[1])
                if rank > 0:
                    product["salesrank"] = rank
            except ValueError:
                pass
        elif line.startswith("similar:"):
            product["similar"] = line.split()[2:]
        elif line.startswith("|"):
            product["categories"].append(line)
        elif line.startswith("reviews:"):
            parts = line.split()
            try:
                if int(parts[2]) > 0:
                    product["avg_rating"] = float(parts[7])
            except (ValueError, IndexError):
                pass
        elif line[0].isdigit():
            parts = line.split()
            try:
                review = {
                    "date": datetime.strptime(parts[0], "%Y-%m-%d").strftime("%Y-%m-%d"),
                    "customer_id": parts[2],
                    "rating": int(parts[4]),
                    "votes": int(parts[6]),
                    "helpful": int(parts[8])
                }
            except (ValueError, IndexError):
                continue
            if review["rating"] < 1 or review["rating"] > 5:
                continue
            if review["helpful"] < 0 or review["helpful"] > review["votes"]:
                continue
            key = tuple(review.values())
            if key in seen:
                duplicates += 1
            else:
                seen.add(key)
                review["product_id"] = product["_id"]
                reviews.append(review)

    if product["_id"] != "":
        product["review_count"] = len(seen)
        products.append(product)

with open("data/products.json", "w", encoding="utf-8") as file:
    json.dump(products, file)
with open("data/reviews.json", "w", encoding="utf-8") as file:
    json.dump(reviews, file)

summary = {
    "products": len(products),
    "reviews": len(reviews),
    "duplicate_reviews_removed": duplicates,
    "seconds": round(time.time() - start, 3),
}
with open("results/preparation.json", "w", encoding="utf-8") as file:
    json.dump(summary, file, indent=2)

print(summary)
