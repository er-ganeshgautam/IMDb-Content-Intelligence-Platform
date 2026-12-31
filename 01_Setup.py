# Databricks notebook source
import re
from datetime import date

dbutils.widgets.text("catalog", "imdb_dev")
dbutils.widgets.text("volume", "raw_files")
dbutils.widgets.text("load_date", "")   # blank = today

catalog = dbutils.widgets.get("catalog").strip()
volume = dbutils.widgets.get("volume").strip()
load_date = dbutils.widgets.get("load_date").strip() or date.today().isoformat()

for name in (catalog, volume):
    assert re.fullmatch(r"[a-z][a-z0-9_]*", name), f"Invalid name: {name}"
date.fromisoformat(load_date)   # fails on a bad date

spark.sql(f"CREATE CATALOG IF NOT EXISTS {catalog}")

schemas = {
    "landing": "Original source files",
    "bronze": "Raw data as received",
    "silver": "Cleaned and validated data",
    "quarantine": "Rows that failed quality rules",
    "gold": "Business marts",
}
for schema, comment in schemas.items():
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema} COMMENT '{comment}'")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.landing.{volume}")

datasets = ["title.basics", "title.ratings", "title.crew", "title.principals",
            "title.akas", "title.episode", "name.basics"]
for d in datasets:
    path = f"/Volumes/{catalog}/landing/{volume}/{d.replace('.', '_')}/load_date={load_date}"
    dbutils.fs.mkdirs(path)
    print(f"{d}.tsv.gz  ->  {path}")

# COMMAND ----------


from datetime import date
import os

# Parameters
catalog = "imdb_dev"
volume = "raw_files"

load_date = (
    dbutils.widgets.get("load_date").strip()
    or date.today().isoformat()
)

base_path = f"/Volumes/{catalog}/landing/{volume}"

datasets = {
    "title_basics": "title.basics.tsv",
    "title_ratings": "title.ratings.tsv",
    "title_crew": "title.crew.tsv",
    "title_principals": "title.principals.tsv",
    "title_akas": "title.akas.tsv",
    "title_episode": "title.episode.tsv",
    "name_basics": "name.basics.tsv"
}

results = []

for dataset, expected_file in datasets.items():

    folder = (
        f"{base_path}/{dataset}/"
        f"load_date={load_date}/"
    )

    files = dbutils.fs.ls(folder)

    matching_files = [
        f for f in files
        if f.name == expected_file
    ]

    if len(matching_files) != 1:
        raise Exception(
            f"Expected exactly one {expected_file} "
            f"in {folder}"
        )

    file_info = matching_files[0]

    if file_info.size == 0:
        raise Exception(f"Empty file: {expected_file}")

    results.append({
        "dataset": dataset,
        "filename": expected_file,
        "size_bytes": file_info.size,
        "status": "VALIDATED",
        "path": file_info.path
    })

display(spark.createDataFrame(results))


# COMMAND ----------

base_path = "/Volumes/imdb_dev/landing/raw_files"

# Create delivery and completion-marker directories
dbutils.fs.mkdirs(f"{base_path}/deliveries")
dbutils.fs.mkdirs(f"{base_path}/ready")

# Verify the structure
display(dbutils.fs.ls(base_path))

# COMMAND ----------

path = "/Volumes/imdb_dev/landing/raw_files/title_ratings/load_date=2026-12-31/"

display(dbutils.fs.ls(path))