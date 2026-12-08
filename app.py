import json
import os
import subprocess
import sys
import pandas as pd
import streamlit as st
from pymongo import MongoClient

client = MongoClient("mongodb://127.0.0.1:27018")
db = client.rainforest_simple

st.title("Rainforest Product Explorer")

st.subheader("Product Search")
group = st.selectbox("Group", ["Book", "DVD", "Music", "Video"])
min_rating = st.slider("Minimum Rating", 1.0, 5.0, 4.5, 0.5)
min_reviews = st.number_input("Minimum Reviews", 0, 5000, 100)

rows = list(db.products.find(
    {"group": group, "avg_rating": {"$gte": min_rating}, "review_count": {"$gte": int(min_reviews)}},
    {"_id": 1, "title": 1, "group": 1, "avg_rating": 1, "review_count": 1},
).sort("review_count", -1).limit(10))

if rows:
    df = pd.DataFrame(rows)
    st.dataframe(df)
    st.bar_chart(df.set_index("_id")["review_count"])

st.subheader("Common Product Pairs")
if st.button("Run Spark FPGrowth"):
    with st.spinner("Running Spark FPGrowth..."):
        subprocess.run([sys.executable, "patterns.py"], check=True)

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
