import json
import os
import re
import subprocess
import sys
import pandas as pd
import streamlit as st
from pymongo import MongoClient

client = MongoClient("mongodb://127.0.0.1:27018", serverSelectionTimeoutMS=3000)
db = client.rainforest_simple

st.title("Rainforest Product Explorer")

st.subheader("Product Search")
group = st.selectbox("Group", ["Book", "DVD", "Music", "Video"])
search = st.text_input("Title or Listing ID (optional)")
min_rating, max_rating = st.slider("Rating Range", 1.0, 5.0, (4.5, 5.0), 0.5)
col1, col2 = st.columns(2)
min_reviews = col1.number_input("Min Reviews", 0, 10000, 100)
max_reviews = col2.number_input("Max Reviews", 0, 10000, 5000)

query = {
    "group": group,
    "avg_rating": {"$gte": min_rating, "$lte": max_rating},
    "review_count": {"$gte": int(min_reviews), "$lte": int(max_reviews)},
}
term = search.strip()
if term:
    query["$or"] = [
        {"_id": term},
        {"title": {"$regex": re.escape(term), "$options": "i"}},
    ]

if min_reviews > max_reviews:
    st.warning("Min Reviews cannot be greater than Max Reviews.")
    rows = []
else:
    try:
        rows = list(db.products.find(
            query,
            {"_id": 1, "title": 1, "group": 1, "avg_rating": 1, "review_count": 1},
        ).sort("review_count", -1).limit(10))
    except Exception as err:
        st.error(f"Could not query MongoDB (make sure python cluster.py start is running): {err}")
        rows = []

    if rows:
        df = pd.DataFrame(rows)
        st.dataframe(df)
        st.bar_chart(df.set_index("_id")["review_count"])
    else:
        st.warning("No matching products found for those filters.")

st.subheader("Common Product Pairs")
if st.button("Run Spark FPGrowth"):
    with st.spinner("Running Spark FPGrowth..."):
        try:
            subprocess.run([sys.executable, "patterns.py"], check=True)
        except Exception as err:
            st.error(f"Spark job failed: {err}")

if os.path.exists("results/patterns.json"):
    with open("results/patterns.json", encoding="utf-8") as file:
        data = json.load(file)
    st.write("Training customers:", data["train_customers"], "| Testing customers:", data["test_customers"], "| Seconds:", data["seconds"])
    pairs_rows = []
    for p in data["pairs"]:
        pairs_rows.append({
            "pair": p["products"][0] + " / " + p["products"][1],
            "title_1": p["titles"][0],
            "title_2": p["titles"][1],
            "train_customers": p["train_customers"],
            "test_customers": p["test_customers"],
        })
    pairs_df = pd.DataFrame(pairs_rows)
    st.dataframe(pairs_df)
    st.bar_chart(pairs_df.set_index("pair")[["train_customers", "test_customers"]])
