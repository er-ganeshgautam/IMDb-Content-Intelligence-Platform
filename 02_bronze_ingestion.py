# Databricks notebook source

import re
from datetime import date

# ==========================================
# 1. Pipeline parameters
# ==========================================

dbutils.widgets.text("catalog", "imdb_dev")
dbutils.widgets.text("load_date", date.today().isoformat())

catalog = dbutils.widgets.get("catalog").strip()
load_date = dbutils.widgets.get("load_date").strip()

assert re.fullmatch(r"[a-z][a-z0-9_]*", catalog)
date.fromisoformat(load_date)

# ==========================================
# 2. Source and target configuration
# ==========================================

source_volume = "raw_files"
landing_schema = "landing"
bronze_schema = "bronze"

source_base = (
    f"/Volumes/{catalog}/{landing_schema}/"
    f"{source_volume}"
)

target_database = f"{catalog}.{bronze_schema}"

print("Catalog:", catalog)
print("Load date:", load_date)
print("Source:", source_base)
print("Target:", target_database)


# COMMAND ----------


datasets = {
    "title_basics": "title.basics.tsv",
    "title_ratings": "title.ratings.tsv",
    "title_crew": "title.crew.tsv",
    "title_principals": "title.principals.tsv",
    "title_akas": "title.akas.tsv",
    "title_episode": "title.episode.tsv",
    "name_basics": "name.basics.tsv"
}

for dataset, filename in datasets.items():

    source_path = (
        f"{source_base}/{dataset}/"
        f"load_date={load_date}/{filename}"
    )

    target_table = f"brz_{dataset}"

    print(f"\nDataset: {dataset}")
    print(f"Source: {source_path}")
    print(f"Target: {target_database}.{target_table}")


# COMMAND ----------


from pyspark.sql.functions import (
    col,
    lit,
    current_timestamp
)

# ==========================================
# 1. Dataset configuration
# ==========================================

dataset = "title_basics"
filename = "title.basics.tsv"

target_table = f"{catalog}.bronze.brz_{dataset}"

source_path = (
    f"{source_base}/{dataset}/"
    f"load_date={load_date}/{filename}"
)

# ==========================================
# 2. Read original TSV
# ==========================================

df = (
    spark.read
    .format("csv")
    .option("header", "true")
    .option("sep", "\t")
    .option("inferSchema", "false")
    .option("encoding", "UTF-8")
    .option("mode", "PERMISSIVE")
    .option("nullValue", "__IMDB_NULL_SENTINEL__")
    .load(source_path)
)

# ==========================================
# 3. Add ingestion metadata
# ==========================================

bronze_df = (
    df
    .withColumn(
        "_source_file",
        col("_metadata.file_path")
    )
    .withColumn("_load_date", lit(load_date))
    .withColumn("_ingested_at", current_timestamp())
)

# Remove the internal metadata struct
bronze_df = bronze_df.drop("_metadata")

# ==========================================
# 4. Write to Delta
# ==========================================

table_exists = spark.catalog.tableExists(target_table)

if table_exists:

    (
        bronze_df.write
        .format("delta")
        .mode("overwrite")
        .option(
            "replaceWhere",
            f"_load_date = '{load_date}'"
        )
        .saveAsTable(target_table)
    )

else:

    (
        bronze_df.write
        .format("delta")
        .mode("append")
        .partitionBy("_load_date")
        .saveAsTable(target_table)
    )

print(f"Successfully loaded: {target_table}")


# COMMAND ----------


table = f"{catalog}.bronze.brz_title_basics"

print("Total records:", spark.table(table).count())

display(
    spark.table(table).limit(10)
)

display(
    spark.table(table)
    .groupBy("_load_date")
    .count()
)


# COMMAND ----------


from pyspark.sql import functions as F

table = f"{catalog}.bronze.brz_title_basics"

bronze_df = spark.table(table)

# ==========================================
# 1. Basic table statistics
# ==========================================

total_records = bronze_df.count()

print(f"Table: {table}")
print(f"Total records: {total_records:,}")

# ==========================================
# 2. Snapshot validation
# ==========================================

display(
    bronze_df
    .groupBy("_load_date")
    .agg(
        F.count("*").alias("total_records"),
        F.countDistinct("_source_file").alias("source_files"),
        F.min("_ingested_at").alias("first_ingestion"),
        F.max("_ingested_at").alias("last_ingestion")
    )
    .orderBy("_load_date")
)

# ==========================================
# 3. Schema validation
# ==========================================

print("Bronze schema:")

bronze_df.printSchema()

# ==========================================
# 4. Null analysis for key identifier
# ==========================================

display(
    bronze_df.select(
        F.count("*").alias("total_rows"),
        F.sum(
            F.when(
                F.col("tconst").isNull(),
                1
            ).otherwise(0)
        ).alias("null_tconst")
    )
)

# ==========================================
# 5. Sample records
# ==========================================

display(bronze_df.limit(10))


# COMMAND ----------


from pyspark.sql import functions as F

def ingest_to_bronze(
    dataset_name,
    source_filename,
    load_date,
    catalog="imdb_dev",
    source_volume="raw_files"
):
    """
    Ingest one IMDb TSV snapshot into a Bronze Delta table.

    - Preserves original source values as strings.
    - Adds ingestion metadata.
    - Supports repeatable snapshot ingestion.
    - Preserves previous snapshot dates.
    """

    source_path = (
        f"/Volumes/{catalog}/landing/{source_volume}/"
        f"{dataset_name}/load_date={load_date}/"
        f"{source_filename}"
    )

    target_table = (
        f"{catalog}.bronze.brz_{dataset_name}"
    )

    print(f"\nProcessing: {dataset_name}")
    print(f"Source: {source_path}")
    print(f"Target: {target_table}")

    # 1. Read TSV source
    source_df = (
        spark.read
        .format("csv")
        .option("header", "true")
        .option("sep", "\t")
        .option("inferSchema", "false")
        .option("encoding", "UTF-8")
        .option("mode", "PERMISSIVE")
        .option("nullValue", "__IMDB_NULL_SENTINEL__")
        .load(source_path)
    )

    # 2. Add metadata
    bronze_df = (
        source_df
        .withColumn(
            "_source_file",
            F.col("_metadata.file_path")
        )
        .withColumn(
            "_load_date",
            F.lit(load_date)
        )
        .withColumn(
            "_ingested_at",
            F.current_timestamp()
        )
        .drop("_metadata")
    )

    # 3. Write Delta table
    if spark.catalog.tableExists(target_table):

        (
            bronze_df.write
            .format("delta")
            .mode("overwrite")
            .option(
                "replaceWhere",
                f"_load_date = '{load_date}'"
            )
            .saveAsTable(target_table)
        )

        write_mode = "Snapshot replaced"

    else:

        (
            bronze_df.write
            .format("delta")
            .mode("append")
            .partitionBy("_load_date")
            .saveAsTable(target_table)
        )

        write_mode = "New table created"

    # 4. Return ingestion metrics
    record_count = spark.table(target_table).filter(
        F.col("_load_date") == load_date
    ).count()

    result = {
        "dataset": dataset_name,
        "target_table": target_table,
        "load_date": load_date,
        "records_loaded": record_count,
        "status": "SUCCESS",
        "write_mode": write_mode
    }

    print(f"Completed: {record_count:,} records")
    print(f"Operation: {write_mode}")

    return result


# COMMAND ----------


datasets_to_load = {
    "title_ratings": "title.ratings.tsv",
    "title_crew": "title.crew.tsv",
    "title_principals": "title.principals.tsv",
    "title_akas": "title.akas.tsv",
    "title_episode": "title.episode.tsv",
    "name_basics": "name.basics.tsv"
}

ingestion_results = []

for dataset_name, filename in datasets_to_load.items():

    result = ingest_to_bronze(
        dataset_name=dataset_name,
        source_filename=filename,
        load_date=load_date,
        catalog=catalog,
        source_volume=source_volume
    )

    ingestion_results.append(result)

print("\nAll ingestion operations completed.")

display(spark.createDataFrame(ingestion_results))


# COMMAND ----------


from pyspark.sql import functions as F

all_datasets = [
    "title_basics",
    "title_ratings",
    "title_crew",
    "title_principals",
    "title_akas",
    "title_episode",
    "name_basics"
]

validation_results = []

for dataset_name in all_datasets:

    table_name = f"{catalog}.bronze.brz_{dataset_name}"

    df = spark.table(table_name)

    snapshot_df = df.filter(
        F.col("_load_date") == load_date
    )

    metrics = snapshot_df.agg(
        F.count("*").alias("record_count"),
        F.countDistinct("_source_file").alias("source_files"),
        F.sum(
            F.when(
                F.col("_source_file").isNull(), 1
            ).otherwise(0)
        ).alias("missing_source_file")
    ).first()

    validation_results.append({
        "dataset": dataset_name,
        "table_name": table_name,
        "load_date": load_date,
        "records": metrics["record_count"],
        "source_files": metrics["source_files"],
        "missing_source_file": metrics["missing_source_file"]
    })

display(spark.createDataFrame(validation_results))
