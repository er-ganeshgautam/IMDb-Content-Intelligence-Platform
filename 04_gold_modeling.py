# Databricks notebook source

from pyspark.sql import functions as F

catalog = "imdb_dev"

silver_tables = [
    "slv_title_basics",
    "slv_title_ratings",
    "slv_title_crew",
    "slv_title_episode",
    "slv_title_principals",
    "slv_title_akas",
    "slv_name_basics"
]

results = []

for table_name in silver_tables:

    table = f"{catalog}.silver.{table_name}"

    df = spark.table(table)

    summary = df.agg(
        F.max("_load_date").alias("latest_load_date"),
        F.count("*").alias("total_records")
    ).first()

    results.append((
        table_name,
        str(summary["latest_load_date"]),
        summary["total_records"],
        "AVAILABLE"
    ))

readiness_df = spark.createDataFrame(
    results,
    [
        "table_name",
        "latest_load_date",
        "total_records",
        "status"
    ]
)

display(readiness_df)

# Verify snapshot consistency
snapshot_dates = {
    row["latest_load_date"]
    for row in readiness_df.collect()
}

if len(snapshot_dates) == 1:
    print("GOLD READINESS: PASSED")
    print("Snapshot date:", list(snapshot_dates)[0])
else:
    print("GOLD READINESS: REVIEW")
    print("Different snapshot dates found:", snapshot_dates)


# COMMAND ----------

# MAGIC %md
# MAGIC # 05 - Gold Dimensional Modeling
# MAGIC
# MAGIC ## 1. Purpose
# MAGIC Define conformed dimensions shared across the three IMDb data marts.
# MAGIC
# MAGIC ## 2. Business Keys
# MAGIC - tconst
# MAGIC - nconst
# MAGIC - genre
# MAGIC - region
# MAGIC - language
# MAGIC
# MAGIC ## 3. Surrogate Key Strategy
# MAGIC
# MAGIC ## 4. Dimension Design
# MAGIC - dim_title
# MAGIC - dim_name
# MAGIC - dim_genre
# MAGIC - dim_region
# MAGIC - dim_language
# MAGIC
# MAGIC ## 5. Historical Strategy
# MAGIC - Latest snapshot dimensions
# MAGIC - Future SCD considerations
# MAGIC
# MAGIC ## 6. Data Quality Rules
# MAGIC
# MAGIC ## 7. Governance and Lineage

# COMMAND ----------

# MAGIC %md
# MAGIC
# MAGIC # 8. Dimension Specifications
# MAGIC
# MAGIC ## 8.1 dim_title
# MAGIC
# MAGIC - Source: silver.slv_title_basics
# MAGIC - Grain: One record per tconst
# MAGIC - Business Key: tconst
# MAGIC - Surrogate Key: title_key
# MAGIC - History Strategy: SCD Type 1
# MAGIC - Snapshot Strategy: Latest successfully processed snapshot
# MAGIC - Genre Handling: Separate dim_genre and bridge_title_genres
# MAGIC - Rating Handling: Separate fact_title_ratings
# MAGIC
# MAGIC ## 8.2 dim_name
# MAGIC
# MAGIC - Source: silver.slv_name_basics
# MAGIC - Grain: One record per nconst
# MAGIC - Business Key: nconst
# MAGIC - Surrogate Key: name_key
# MAGIC - History Strategy: SCD Type 1
# MAGIC - Snapshot Strategy: Latest successfully processed snapshot
# MAGIC - Profession Handling: Retain source array initially
# MAGIC - Credit Handling: Separate principal and crew relationships
# MAGIC
# MAGIC ## 8.3 Supporting Dimensions
# MAGIC
# MAGIC - dim_genre
# MAGIC - dim_region
# MAGIC - dim_language
# MAGIC
# MAGIC ## 8.4 Governance Rules
# MAGIC
# MAGIC - Business key uniqueness
# MAGIC - Surrogate key uniqueness
# MAGIC - Nullable descriptive attributes
# MAGIC - Source lineage
# MAGIC - Unknown dimension members
# MAGIC - Quarantine preservation
# MAGIC - Validated latest snapshot selection
# MAGIC

# COMMAND ----------


from pyspark.sql import functions as F

catalog = "imdb_dev"

title_source = f"{catalog}.silver.slv_title_basics"
name_source = f"{catalog}.silver.slv_name_basics"

# Inspect source schemas
print("TITLE BASICS SCHEMA")
spark.table(title_source).printSchema()

print("\nNAME BASICS SCHEMA")
spark.table(name_source).printSchema()

# Inspect latest available snapshots
for table_name in [title_source, name_source]:

    print(f"\nSnapshot information: {table_name}")

    display(
        spark.table(table_name)
        .groupBy("_load_date")
        .count()
        .orderBy(F.desc("_load_date"))
        .limit(5)
    )


# COMMAND ----------

# MAGIC %sql
# MAGIC -- 1. Allow access to the catalog
# MAGIC GRANT USE CATALOG
# MAGIC ON CATALOG imdb_dev
# MAGIC TO `YOUR_PRINCIPAL_NAME`;
# MAGIC
# MAGIC -- 2. Allow access to the Gold schema
# MAGIC GRANT USE SCHEMA
# MAGIC ON SCHEMA imdb_dev.gold_lf
# MAGIC TO `YOUR_PRINCIPAL_NAME`;
# MAGIC
# MAGIC -- 3. Allow reading a specific Gold table
# MAGIC GRANT SELECT
# MAGIC ON TABLE imdb_dev.gold_lf.dim_title
# MAGIC TO `YOUR_PRINCIPAL_NAME`;

# COMMAND ----------

from pyspark.sql import functions as F

catalog = "imdb_dev"

# Source tables
title_source = f"{catalog}.silver.slv_title_basics"
name_source = f"{catalog}.silver.slv_name_basics"

# Target tables
title_target = f"{catalog}.gold.dim_title"
name_target = f"{catalog}.gold.dim_name"


def build_dimension(
    source_table,
    target_table,
    business_key,
    namespace,
    selected_columns
):
    print(f"\nBuilding {target_table}")

    source_df = spark.table(source_table)

    # Identify the latest available Silver snapshot
    latest_load_date = (
        source_df
        .agg(F.max("_load_date").alias("latest_date"))
        .first()["latest_date"]
    )

    if latest_load_date is None:
        raise ValueError(f"No snapshot found in {source_table}")

    print(f"Latest snapshot: {latest_load_date}")

    # Select only the latest snapshot
    snapshot_df = source_df.filter(
        F.col("_load_date") == latest_load_date
    )

    # Check for null business keys
    null_key_count = snapshot_df.filter(
        F.col(business_key).isNull()
    ).count()

    if null_key_count > 0:
        raise ValueError(
            f"{null_key_count} null {business_key} values found"
        )

    # Check for duplicate business keys
    duplicate_exists = (
        snapshot_df
        .groupBy(business_key)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if duplicate_exists > 0:
        raise ValueError(
            f"Duplicate {business_key} values found in {source_table}"
        )

    # Select and rename business attributes
    dimension_df = snapshot_df.select(*selected_columns)

    # Generate deterministic, namespaced surrogate key
    dimension_df = dimension_df.withColumn(
        "surrogate_key",
        F.xxhash64(
            F.concat(
                F.lit(namespace),
                F.col(business_key)
            )
        )
    )

    # Rename surrogate key to the dimension-specific name
    surrogate_column = (
        "title_key" if business_key == "tconst" else "name_key"
    )

    dimension_df = (
        dimension_df
        .withColumnRenamed("surrogate_key", surrogate_column)
        .withColumn("source_load_date", F.to_date("_load_date"))
        .withColumn("gold_processed_at", F.current_timestamp())
        .drop("_load_date")
    )

    # Check for hash collisions
    collision_exists = (
        dimension_df
        .groupBy(surrogate_column)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )

    if collision_exists > 0:
        raise ValueError(
            f"Surrogate key collision detected in {target_table}"
        )

    # Initial development build: overwrite the target table
    (
        dimension_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(target_table)
    )

    print(f"Successfully created: {target_table}")
    print(f"Records written: {dimension_df.count():,}")

    return spark.table(target_table)


# --------------------------------------------------
# 1. DIM_TITLE
# --------------------------------------------------

dim_title = build_dimension(
    source_table=title_source,
    target_table=title_target,
    business_key="tconst",
    namespace="TITLE:",
    selected_columns=[
        F.col("tconst"),
        F.col("titleType").alias("title_type"),
        F.col("primaryTitle").alias("primary_title"),
        F.col("originalTitle").alias("original_title"),
        F.col("isAdult").alias("is_adult"),
        F.col("startYear").alias("start_year"),
        F.col("endYear").alias("end_year"),
        F.col("runtimeMinutes").alias("runtime_minutes"),
        F.col("_load_date")
    ]
)


# --------------------------------------------------
# 2. DIM_NAME
# --------------------------------------------------

dim_name = build_dimension(
    source_table=name_source,
    target_table=name_target,
    business_key="nconst",
    namespace="NAME:",
    selected_columns=[
        F.col("nconst"),
        F.col("primaryName").alias("primary_name"),
        F.col("birthYear").alias("birth_year"),
        F.col("deathYear").alias("death_year"),
        F.col("primaryProfession").alias("primary_profession"),
        F.col("_load_date")
    ]
)

# COMMAND ----------

print("DIM_TITLE")
display(
    spark.table("imdb_dev.gold.dim_title")
    .orderBy("tconst")
    .limit(10)
)

print("DIM_NAME")
display(
    spark.table("imdb_dev.gold.dim_name")
    .orderBy("nconst")
    .limit(10)
)

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'dim_title' AS table_name,
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT tconst) AS unique_business_keys,
# MAGIC     COUNT(DISTINCT title_key) AS unique_surrogate_keys
# MAGIC FROM imdb_dev.gold.dim_title
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'dim_name',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT nconst),
# MAGIC     COUNT(DISTINCT name_key)
# MAGIC FROM imdb_dev.gold.dim_name;

# COMMAND ----------

from pyspark.sql import functions as F

title_source = spark.table("imdb_dev.silver.slv_title_basics")

# Get the latest Silver snapshot
latest_load_date = (
    title_source
    .agg(F.max("_load_date").alias("latest_date"))
    .first()["latest_date"]
)

latest_titles = title_source.filter(
    F.col("_load_date") == latest_load_date
)

# Extract individual genres from the array
genre_values = (
    latest_titles
    .select(F.explode_outer("genres").alias("genre"))
)

print("Genre quality summary")

display(
    genre_values.agg(
        F.count("*").alias("total_genre_rows"),
        F.count("genre").alias("non_null_genres"),
        F.sum(
            F.when(
                F.col("genre").isNull() |
                (F.trim(F.col("genre")) == ""),
                1
            ).otherwise(0)
        ).alias("null_or_blank_genres")
    )
)

print("Distinct genre values and counts")

display(
    genre_values
    .filter(
        F.col("genre").isNotNull() &
        (F.trim(F.col("genre")) != "")
    )
    .groupBy("genre")
    .count()
    .orderBy("genre")
)

# COMMAND ----------

from pyspark.sql import functions as F

source_table = "imdb_dev.silver.slv_title_basics"
target_table = "imdb_dev.gold.dim_genre"

# Find the latest Silver snapshot
source_df = spark.table(source_table)

latest_load_date = (
    source_df
    .agg(F.max("_load_date").alias("latest_date"))
    .first()["latest_date"]
)

# Extract and normalize individual genre names
genre_df = (
    source_df
    .filter(F.col("_load_date") == latest_load_date)
    .select(F.explode("genres").alias("genre_name"))
    .select(F.trim("genre_name").alias("genre_name"))
    .filter(
        F.col("genre_name").isNotNull() &
        (F.col("genre_name") != "")
    )
    .distinct()
)

# Generate deterministic surrogate keys
dim_genre = (
    genre_df
    .withColumn(
        "genre_key",
        F.xxhash64(
            F.concat(F.lit("GENRE:"), F.col("genre_name"))
        )
    )
    .withColumn(
        "source_load_date",
        F.to_date(F.lit(latest_load_date))
    )
    .withColumn(
        "gold_processed_at",
        F.current_timestamp()
    )
    .select(
        "genre_key",
        "genre_name",
        "source_load_date",
        "gold_processed_at"
    )
)

# Validate genre names and surrogate keys
if dim_genre.filter(
    F.col("genre_key").isNull()
).limit(1).count() > 0:
    raise ValueError("Null genre surrogate key found")

if (
    dim_genre.groupBy("genre_name")
    .count()
    .filter(F.col("count") > 1)
    .limit(1)
    .count() > 0
):
    raise ValueError("Duplicate genre names found")

if (
    dim_genre.groupBy("genre_key")
    .count()
    .filter(F.col("count") > 1)
    .limit(1)
    .count() > 0
):
    raise ValueError("Genre surrogate key collision detected")

# Write Gold dimension
(
    dim_genre.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Genre records: {dim_genre.count():,}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     genre_key,
# MAGIC     genre_name,
# MAGIC     source_load_date
# MAGIC FROM imdb_dev.gold.dim_genre
# MAGIC ORDER BY genre_name;

# COMMAND ----------

from pyspark.sql import functions as F

source_table = "imdb_dev.silver.slv_title_basics"
title_dim_table = "imdb_dev.gold.dim_title"
genre_dim_table = "imdb_dev.gold.dim_genre"
target_table = "imdb_dev.gold.bridge_title_genres"

# Get the latest Silver snapshot
source_df = spark.table(source_table)

latest_load_date = (
    source_df
    .agg(F.max("_load_date").alias("latest_date"))
    .first()["latest_date"]
)

# Extract title-genre associations
title_genre_source = (
    source_df
    .filter(F.col("_load_date") == latest_load_date)
    .select(
        "tconst",
        F.explode("genres").alias("genre_name")
    )
    .select(
        "tconst",
        F.trim("genre_name").alias("genre_name")
    )
    .filter(
        F.col("genre_name").isNotNull() &
        (F.col("genre_name") != "")
    )
    .dropDuplicates(["tconst", "genre_name"])
)

# Load dimensions
dim_title = spark.table(title_dim_table).select(
    "title_key", "tconst"
)

dim_genre = spark.table(genre_dim_table).select(
    "genre_key", "genre_name"
)

# Check for unresolved title references
missing_titles = (
    title_genre_source
    .join(dim_title, on="tconst", how="left_anti")
    .limit(1)
    .count()
)

# Check for unresolved genre references
missing_genres = (
    title_genre_source
    .select("genre_name")
    .distinct()
    .join(dim_genre, on="genre_name", how="left_anti")
    .limit(1)
    .count()
)

if missing_titles > 0:
    raise ValueError("Some title associations have no matching dim_title")

if missing_genres > 0:
    raise ValueError("Some genres have no matching dim_genre")

# Resolve business keys to surrogate keys
bridge_title_genres = (
    title_genre_source
    .join(dim_title, on="tconst", how="inner")
    .join(dim_genre, on="genre_name", how="inner")
    .select(
        "title_key",
        "genre_key"
    )
    .withColumn(
        "source_load_date",
        F.to_date(F.lit(latest_load_date))
    )
    .withColumn(
        "gold_processed_at",
        F.current_timestamp()
    )
)

# Write Gold bridge table
(
    bridge_title_genres.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Title-genre associations: {bridge_title_genres.count():,}")

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Overall bridge statistics
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_associations,
# MAGIC     COUNT(DISTINCT title_key) AS titles_with_genres,
# MAGIC     COUNT(DISTINCT genre_key) AS genres_used
# MAGIC FROM imdb_dev.gold.bridge_title_genres;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     title_key,
# MAGIC     genre_key,
# MAGIC     COUNT(*) AS duplicate_count
# MAGIC FROM imdb_dev.gold.bridge_title_genres
# MAGIC GROUP BY title_key, genre_key
# MAGIC HAVING COUNT(*) > 1
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     g.genre_name,
# MAGIC     COUNT(DISTINCT b.title_key) AS total_titles
# MAGIC FROM imdb_dev.gold.bridge_title_genres b
# MAGIC JOIN imdb_dev.gold.dim_genre g
# MAGIC     ON b.genre_key = g.genre_key
# MAGIC GROUP BY g.genre_name
# MAGIC ORDER BY total_titles DESC;

# COMMAND ----------

from pyspark.sql import functions as F

ratings_source = "imdb_dev.silver.slv_title_ratings"
title_dim_table = "imdb_dev.gold.dim_title"
target_table = "imdb_dev.gold.fact_title_ratings"

# Read Silver ratings
ratings_df = spark.table(ratings_source)

# Identify latest available ratings snapshot
latest_load_date = (
    ratings_df
    .agg(F.max("_load_date").alias("latest_date"))
    .first()["latest_date"]
)

print(f"Ratings snapshot: {latest_load_date}")

# Filter the snapshot
ratings_snapshot = ratings_df.filter(
    F.col("_load_date") == latest_load_date
)

# Check business key validity
if ratings_snapshot.filter(
    F.col("tconst").isNull()
).limit(1).count() > 0:
    raise ValueError("Null tconst found in ratings")

# Check duplicate ratings
if (
    ratings_snapshot
    .groupBy("tconst")
    .count()
    .filter(F.col("count") > 1)
    .limit(1)
    .count() > 0
):
    raise ValueError("Duplicate title ratings found")

# Load title dimension
dim_title = spark.table(title_dim_table).select(
    "title_key",
    "tconst"
)

# Identify ratings without a valid title dimension record
unmatched_ratings = ratings_snapshot.join(
    dim_title,
    on="tconst",
    how="left_anti"
)

unmatched_count = unmatched_ratings.count()

print(f"Ratings without a valid title dimension: {unmatched_count:,}")

# Resolve ratings to title surrogate keys
fact_title_ratings = (
    ratings_snapshot
    .join(dim_title, on="tconst", how="inner")
    .select(
        "title_key",
        F.to_date("_load_date").alias("snapshot_date"),
        F.col("averageRating").alias("average_rating"),
        F.col("numVotes").alias("num_votes")
    )
    .withColumn(
        "gold_processed_at",
        F.current_timestamp()
    )
)

# Validate rating values
invalid_ratings = fact_title_ratings.filter(
    (F.col("average_rating") < 0) |
    (F.col("average_rating") > 10) |
    (F.col("num_votes") < 0) |
    F.col("average_rating").isNull() |
    F.col("num_votes").isNull()
).limit(1).count()

if invalid_ratings > 0:
    raise ValueError("Invalid rating measures found")

# Validate fact grain: one title per snapshot
duplicate_fact_rows = (
    fact_title_ratings
    .groupBy("title_key", "snapshot_date")
    .count()
    .filter(F.col("count") > 1)
    .limit(1)
    .count()
)

if duplicate_fact_rows > 0:
    raise ValueError("Duplicate title-snapshot records found")

# Write Gold fact table
(
    fact_title_ratings.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .saveAsTable(target_table)
)

print(f"Created {target_table}")
print(f"Fact records: {fact_title_ratings.count():,}")
print(f"Excluded unmatched records: {unmatched_count:,}")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_rating_records,
# MAGIC     COUNT(DISTINCT title_key) AS distinct_titles,
# MAGIC     COUNT(DISTINCT snapshot_date) AS snapshot_count,
# MAGIC     MIN(average_rating) AS min_rating,
# MAGIC     MAX(average_rating) AS max_rating,
# MAGIC     MIN(num_votes) AS min_votes,
# MAGIC     MAX(num_votes) AS max_votes,
# MAGIC     ROUND(AVG(average_rating), 2) AS overall_average_rating,
# MAGIC     SUM(num_votes) AS total_votes
# MAGIC FROM imdb_dev.gold.fact_title_ratings;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     snapshot_date,
# MAGIC     COUNT(*) AS rating_records,
# MAGIC     ROUND(AVG(average_rating), 2) AS average_rating,
# MAGIC     SUM(num_votes) AS total_votes
# MAGIC FROM imdb_dev.gold.fact_title_ratings
# MAGIC GROUP BY snapshot_date
# MAGIC ORDER BY snapshot_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     t.primary_title,
# MAGIC     t.title_type,
# MAGIC     t.start_year,
# MAGIC     f.average_rating,
# MAGIC     f.num_votes
# MAGIC FROM imdb_dev.gold.fact_title_ratings f
# MAGIC JOIN imdb_dev.gold.dim_title t
# MAGIC     ON f.title_key = t.title_key
# MAGIC WHERE f.num_votes >= 10000
# MAGIC ORDER BY f.average_rating DESC, f.num_votes DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     title_key,
# MAGIC     snapshot_date,
# MAGIC     COUNT(*) AS record_count
# MAGIC FROM imdb_dev.gold.fact_title_ratings
# MAGIC GROUP BY title_key, snapshot_date
# MAGIC HAVING COUNT(*) > 1
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT COUNT(*) AS orphan_rating_records
# MAGIC FROM imdb_dev.gold.fact_title_ratings f
# MAGIC LEFT ANTI JOIN imdb_dev.gold.dim_title d
# MAGIC     ON f.title_key = d.title_key;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     SUM(CASE
# MAGIC         WHEN average_rating < 0 OR average_rating > 10
# MAGIC         THEN 1 ELSE 0
# MAGIC     END) AS invalid_ratings,
# MAGIC     SUM(CASE
# MAGIC         WHEN num_votes < 0
# MAGIC         THEN 1 ELSE 0
# MAGIC     END) AS invalid_vote_counts,
# MAGIC     SUM(CASE
# MAGIC         WHEN average_rating IS NULL OR num_votes IS NULL
# MAGIC         THEN 1 ELSE 0
# MAGIC     END) AS null_measures
# MAGIC FROM imdb_dev.gold.fact_title_ratings;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     snapshot_date,
# MAGIC     COUNT(*) AS rating_records,
# MAGIC     ROUND(AVG(average_rating), 2) AS average_rating,
# MAGIC     SUM(num_votes) AS total_votes
# MAGIC FROM imdb_dev.gold.fact_title_ratings
# MAGIC GROUP BY snapshot_date
# MAGIC ORDER BY snapshot_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW imdb_dev.gold.vw_title_performance AS
# MAGIC
# MAGIC SELECT
# MAGIC     d.tconst,
# MAGIC     d.primary_title,
# MAGIC     d.original_title,
# MAGIC     d.title_type,
# MAGIC     d.start_year,
# MAGIC     d.runtime_minutes,
# MAGIC     d.is_adult,
# MAGIC
# MAGIC     f.snapshot_date,
# MAGIC     f.average_rating,
# MAGIC     f.num_votes,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN f.num_votes >= 10000
# MAGIC              AND f.average_rating >= 8.0
# MAGIC         THEN 'Highly Rated'
# MAGIC
# MAGIC         WHEN f.num_votes >= 10000
# MAGIC              AND f.average_rating >= 7.0
# MAGIC         THEN 'Well Rated'
# MAGIC
# MAGIC         WHEN f.num_votes >= 10000
# MAGIC         THEN 'Established Rating'
# MAGIC
# MAGIC         ELSE 'Limited Voting'
# MAGIC     END AS performance_category
# MAGIC
# MAGIC FROM imdb_dev.gold.fact_title_ratings f
# MAGIC
# MAGIC INNER JOIN imdb_dev.gold.dim_title d
# MAGIC     ON f.title_key = d.title_key;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM imdb_dev.gold.vw_title_performance
# MAGIC ORDER BY average_rating DESC, num_votes DESC
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW imdb_dev.gold.vw_top_rated_titles AS
# MAGIC
# MAGIC SELECT
# MAGIC     tconst,
# MAGIC     primary_title,
# MAGIC     title_type,
# MAGIC     start_year,
# MAGIC     runtime_minutes,
# MAGIC     snapshot_date,
# MAGIC     average_rating,
# MAGIC     num_votes,
# MAGIC     performance_category
# MAGIC
# MAGIC FROM imdb_dev.gold.vw_title_performance
# MAGIC
# MAGIC WHERE num_votes >= 10000
# MAGIC
# MAGIC ORDER BY average_rating DESC, num_votes DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM imdb_dev.gold.vw_top_rated_titles
# MAGIC LIMIT 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     title_type,
# MAGIC     COUNT(*) AS qualifying_titles,
# MAGIC     ROUND(AVG(average_rating), 2) AS average_rating,
# MAGIC     SUM(num_votes) AS total_votes
# MAGIC FROM imdb_dev.gold.vw_top_rated_titles
# MAGIC GROUP BY title_type
# MAGIC ORDER BY qualifying_titles DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW imdb_dev.gold.vw_genre_performance AS
# MAGIC
# MAGIC SELECT
# MAGIC     g.genre_key,
# MAGIC     g.genre_name,
# MAGIC     f.snapshot_date,
# MAGIC
# MAGIC     COUNT(DISTINCT f.title_key) AS rated_titles,
# MAGIC
# MAGIC     ROUND(AVG(f.average_rating), 2) AS average_rating,
# MAGIC
# MAGIC     SUM(f.num_votes) AS total_votes,
# MAGIC
# MAGIC     COUNT(DISTINCT CASE
# MAGIC         WHEN f.average_rating >= 8.0
# MAGIC          AND f.num_votes >= 10000
# MAGIC         THEN f.title_key
# MAGIC     END) AS highly_rated_titles,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * COUNT(DISTINCT CASE
# MAGIC             WHEN f.average_rating >= 8.0
# MAGIC              AND f.num_votes >= 10000
# MAGIC             THEN f.title_key
# MAGIC         END)
# MAGIC         / NULLIF(COUNT(DISTINCT f.title_key), 0),
# MAGIC         2
# MAGIC     ) AS highly_rated_percentage
# MAGIC
# MAGIC FROM imdb_dev.gold.bridge_title_genres bg
# MAGIC
# MAGIC INNER JOIN imdb_dev.gold.dim_genre g
# MAGIC     ON bg.genre_key = g.genre_key
# MAGIC
# MAGIC INNER JOIN imdb_dev.gold.fact_title_ratings f
# MAGIC     ON bg.title_key = f.title_key
# MAGIC
# MAGIC GROUP BY
# MAGIC     g.genre_key,
# MAGIC     g.genre_name,
# MAGIC     f.snapshot_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM imdb_dev.gold.vw_genre_performance
# MAGIC ORDER BY average_rating DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     genre_name,
# MAGIC     rated_titles,
# MAGIC     average_rating,
# MAGIC     total_votes,
# MAGIC     highly_rated_titles,
# MAGIC     highly_rated_percentage
# MAGIC FROM imdb_dev.gold.vw_genre_performance
# MAGIC ORDER BY rated_titles DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW imdb_dev.gold.vw_title_type_performance AS
# MAGIC
# MAGIC SELECT
# MAGIC     d.title_type,
# MAGIC     f.snapshot_date,
# MAGIC
# MAGIC     COUNT(DISTINCT f.title_key) AS rated_titles,
# MAGIC
# MAGIC     ROUND(AVG(f.average_rating), 2) AS average_rating,
# MAGIC
# MAGIC     SUM(f.num_votes) AS total_votes,
# MAGIC
# MAGIC     COUNT(DISTINCT CASE
# MAGIC         WHEN f.average_rating >= 8.0
# MAGIC          AND f.num_votes >= 10000
# MAGIC         THEN f.title_key
# MAGIC     END) AS highly_rated_titles,
# MAGIC
# MAGIC     ROUND(
# MAGIC         100.0 * COUNT(DISTINCT CASE
# MAGIC             WHEN f.average_rating >= 8.0
# MAGIC              AND f.num_votes >= 10000
# MAGIC             THEN f.title_key
# MAGIC         END)
# MAGIC         / NULLIF(COUNT(DISTINCT f.title_key), 0),
# MAGIC         2
# MAGIC     ) AS highly_rated_percentage
# MAGIC
# MAGIC FROM imdb_dev.gold.fact_title_ratings f
# MAGIC
# MAGIC INNER JOIN imdb_dev.gold.dim_title d
# MAGIC     ON f.title_key = d.title_key
# MAGIC
# MAGIC GROUP BY
# MAGIC     d.title_type,
# MAGIC     f.snapshot_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM imdb_dev.gold.vw_title_type_performance
# MAGIC ORDER BY rated_titles DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     title_type,
# MAGIC     rated_titles,
# MAGIC     average_rating,
# MAGIC     highly_rated_titles,
# MAGIC     highly_rated_percentage
# MAGIC FROM imdb_dev.gold.vw_title_type_performance
# MAGIC ORDER BY average_rating DESC;

# COMMAND ----------

from pyspark.sql import functions as F

gold_tables = {
    "dim_title": {
        "table": "imdb_dev.gold.dim_title",
        "business_key": "tconst",
        "surrogate_key": "title_key"
    },
    "dim_name": {
        "table": "imdb_dev.gold.dim_name",
        "business_key": "nconst",
        "surrogate_key": "name_key"
    },
    "dim_genre": {
        "table": "imdb_dev.gold.dim_genre",
        "business_key": "genre_name",
        "surrogate_key": "genre_key"
    },
    "fact_title_ratings": {
        "table": "imdb_dev.gold.fact_title_ratings",
        "business_key": "title_key",
        "surrogate_key": None
    }
}

validation_results = []

for table_name, config in gold_tables.items():

    df = spark.table(config["table"])

    total_records = df.count()

    business_key = config["business_key"]

    null_business_keys = df.filter(
        F.col(business_key).isNull()
    ).count()

    duplicate_business_keys = (
        df.groupBy(business_key)
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    if config["surrogate_key"]:
        surrogate_key = config["surrogate_key"]

        null_surrogate_keys = df.filter(
            F.col(surrogate_key).isNull()
        ).count()

        duplicate_surrogate_keys = (
            df.groupBy(surrogate_key)
            .count()
            .filter(F.col("count") > 1)
            .count()
        )
    else:
        null_surrogate_keys = None
        duplicate_surrogate_keys = None

    validation_results.append({
        "table_name": table_name,
        "total_records": total_records,
        "null_business_keys": null_business_keys,
        "duplicate_business_keys": duplicate_business_keys,
        "null_surrogate_keys": null_surrogate_keys,
        "duplicate_surrogate_keys": duplicate_surrogate_keys
    })

display(spark.createDataFrame(validation_results))

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Ratings without a matching title
# MAGIC SELECT COUNT(*) AS orphan_rating_records
# MAGIC FROM imdb_dev.gold.fact_title_ratings f
# MAGIC LEFT ANTI JOIN imdb_dev.gold.dim_title d
# MAGIC     ON f.title_key = d.title_key;
# MAGIC
# MAGIC
# MAGIC -- Genre bridge without a matching title
# MAGIC SELECT COUNT(*) AS orphan_title_genres
# MAGIC FROM imdb_dev.gold.bridge_title_genres b
# MAGIC LEFT ANTI JOIN imdb_dev.gold.dim_title d
# MAGIC     ON b.title_key = d.title_key;
# MAGIC
# MAGIC
# MAGIC -- Genre bridge without a matching genre
# MAGIC SELECT COUNT(*) AS orphan_genres
# MAGIC FROM imdb_dev.gold.bridge_title_genres b
# MAGIC LEFT ANTI JOIN imdb_dev.gold.dim_genre g
# MAGIC     ON b.genre_key = g.genre_key;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     snapshot_date,
# MAGIC     COUNT(*) AS rated_titles,
# MAGIC     ROUND(AVG(average_rating), 2) AS average_rating,
# MAGIC     SUM(num_votes) AS total_votes
# MAGIC FROM imdb_dev.gold.vw_title_performance
# MAGIC GROUP BY snapshot_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     snapshot_date,
# MAGIC     COUNT(*) AS rated_titles,
# MAGIC     ROUND(AVG(average_rating), 2) AS average_rating,
# MAGIC     SUM(num_votes) AS total_votes
# MAGIC FROM imdb_dev.gold.fact_title_ratings
# MAGIC GROUP BY snapshot_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC COMMENT ON TABLE imdb_dev.gold.dim_title IS
# MAGIC 'Shared title dimension. One record per valid IMDb title (tconst) from the latest processed Silver snapshot.';
# MAGIC
# MAGIC COMMENT ON TABLE imdb_dev.gold.dim_name IS
# MAGIC 'Shared person dimension. One record per valid IMDb person (nconst) from the latest processed Silver snapshot.';
# MAGIC
# MAGIC COMMENT ON TABLE imdb_dev.gold.dim_genre IS
# MAGIC 'Shared genre dimension containing distinct nonblank IMDb genre values.';
# MAGIC
# MAGIC COMMENT ON TABLE imdb_dev.gold.bridge_title_genres IS
# MAGIC 'Many-to-many relationship between titles and genres. Grain: one unique title_key and genre_key combination.';
# MAGIC
# MAGIC COMMENT ON TABLE imdb_dev.gold.fact_title_ratings IS
# MAGIC 'IMDb rating snapshot fact table. Grain: one title per source snapshot date.';

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE imdb_dev.gold.fact_title_ratings
# MAGIC ALTER COLUMN average_rating
# MAGIC COMMENT 'IMDb average user rating on a scale of 0 to 10.';

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE imdb_dev.gold.fact_title_ratings
# MAGIC ALTER COLUMN num_votes
# MAGIC COMMENT 'Number of IMDb votes associated with the title at the source snapshot. Not equivalent to viewership.';

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE imdb_dev.gold.fact_title_ratings
# MAGIC ALTER COLUMN snapshot_date
# MAGIC COMMENT 'Date associated with the source IMDb snapshot.';

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE imdb_dev.gold.dim_title
# MAGIC ALTER COLUMN tconst
# MAGIC COMMENT 'IMDb unique title identifier and business key.';

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE imdb_dev.gold.dim_name
# MAGIC ALTER COLUMN nconst
# MAGIC COMMENT 'IMDb unique person identifier and business key.';

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE imdb_dev.gold.dim_genre
# MAGIC ALTER COLUMN genre_name
# MAGIC COMMENT 'IMDb genre classification name.';

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE TABLE EXTENDED imdb_dev.gold.fact_title_ratings;

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE imdb_dev.gold.fact_title_ratings
# MAGIC ALTER COLUMN title_key
# MAGIC COMMENT 'Surrogate key referencing the corresponding title in dim_title.';

# COMMAND ----------

# MAGIC %sql
# MAGIC ALTER TABLE imdb_dev.gold.fact_title_ratings
# MAGIC ALTER COLUMN gold_processed_at
# MAGIC COMMENT 'Timestamp when this Gold record was generated or last processed.';

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'QUARANTINE' AS source_layer,
# MAGIC     CAST(isAdult AS STRING) AS isAdult,
# MAGIC     COUNT(*) AS record_count
# MAGIC FROM imdb_dev.quarantine.qtn_title_basics
# MAGIC GROUP BY isAdult
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'BRONZE' AS source_layer,
# MAGIC     isAdult,
# MAGIC     COUNT(*) AS record_count
# MAGIC FROM imdb_dev.bronze.brz_title_basics
# MAGIC WHERE tconst IN (
# MAGIC     SELECT tconst
# MAGIC     FROM imdb_dev.quarantine.qtn_title_basics
# MAGIC )
# MAGIC GROUP BY isAdult
# MAGIC
# MAGIC ORDER BY source_layer, isAdult;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT region) AS distinct_regions,
# MAGIC     COUNT(DISTINCT language) AS distinct_languages,
# MAGIC     SUM(CASE WHEN region IS NULL OR TRIM(region) = '' THEN 1 ELSE 0 END)
# MAGIC         AS missing_region_records,
# MAGIC     SUM(CASE WHEN language IS NULL OR TRIM(language) = '' THEN 1 ELSE 0 END)
# MAGIC         AS missing_language_records,
# MAGIC     COUNT(DISTINCT titleId) AS distinct_titles
# MAGIC FROM imdb_dev.silver.slv_title_akas;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_episode_records,
# MAGIC     COUNT(DISTINCT tconst) AS distinct_episodes,
# MAGIC     COUNT(DISTINCT parentTconst) AS distinct_parent_titles,
# MAGIC     SUM(CASE WHEN seasonNumber IS NULL THEN 1 ELSE 0 END) AS missing_seasons,
# MAGIC     SUM(CASE WHEN episodeNumber IS NULL THEN 1 ELSE 0 END) AS missing_episode_numbers
# MAGIC FROM imdb_dev.silver.slv_title_episode;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE imdb_dev.gold.dim_region
# MAGIC COMMENT 'Region dimension containing distinct IMDb region codes used for localized title records.'
# MAGIC AS
# MAGIC SELECT
# MAGIC     xxhash64(CONCAT('REGION:', region)) AS region_key,
# MAGIC     region AS region_code,
# MAGIC     CURRENT_DATE() AS source_load_date,
# MAGIC     CURRENT_TIMESTAMP() AS gold_processed_at
# MAGIC FROM (
# MAGIC     SELECT DISTINCT TRIM(region) AS region
# MAGIC     FROM imdb_dev.silver.slv_title_akas
# MAGIC     WHERE region IS NOT NULL
# MAGIC       AND TRIM(region) <> ''
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_regions,
# MAGIC     COUNT(DISTINCT region_code) AS distinct_region_codes,
# MAGIC     COUNT(DISTINCT region_key) AS distinct_region_keys,
# MAGIC     SUM(CASE WHEN region_key IS NULL THEN 1 ELSE 0 END) AS null_keys
# MAGIC FROM imdb_dev.gold.dim_region;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE imdb_dev.gold.dim_language
# MAGIC COMMENT 'Language dimension containing distinct IMDb language codes used for localized title records.'
# MAGIC AS
# MAGIC SELECT
# MAGIC     xxhash64(CONCAT('LANGUAGE:', language)) AS language_key,
# MAGIC     language AS language_code,
# MAGIC     CURRENT_DATE() AS source_load_date,
# MAGIC     CURRENT_TIMESTAMP() AS gold_processed_at
# MAGIC FROM (
# MAGIC     SELECT DISTINCT TRIM(language) AS language
# MAGIC     FROM imdb_dev.silver.slv_title_akas
# MAGIC     WHERE language IS NOT NULL
# MAGIC       AND TRIM(language) <> ''
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_languages,
# MAGIC     COUNT(DISTINCT language_code) AS distinct_language_codes,
# MAGIC     COUNT(DISTINCT language_key) AS distinct_language_keys,
# MAGIC     SUM(CASE WHEN language_key IS NULL THEN 1 ELSE 0 END) AS null_keys
# MAGIC FROM imdb_dev.gold.dim_language;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE imdb_dev.gold.bridge_title_akas
# MAGIC COMMENT 'Bridge table containing IMDb alternative and localized titles by region and language. Grain: one title per source ordering.'
# MAGIC AS
# MAGIC SELECT
# MAGIC     t.title_key,
# MAGIC     a.ordering,
# MAGIC     a.title,
# MAGIC
# MAGIC     r.region_key,
# MAGIC     l.language_key,
# MAGIC
# MAGIC     a.types,
# MAGIC     a.attributes,
# MAGIC     a.isOriginalTitle AS is_original_title,
# MAGIC
# MAGIC     CAST(a._load_date AS DATE) AS source_load_date,
# MAGIC     CURRENT_TIMESTAMP() AS gold_processed_at
# MAGIC
# MAGIC FROM imdb_dev.silver.slv_title_akas a
# MAGIC
# MAGIC INNER JOIN imdb_dev.gold.dim_title t
# MAGIC     ON a.titleId = t.tconst
# MAGIC
# MAGIC LEFT JOIN imdb_dev.gold.dim_region r
# MAGIC     ON TRIM(a.region) = r.region_code
# MAGIC
# MAGIC LEFT JOIN imdb_dev.gold.dim_language l
# MAGIC     ON TRIM(a.language) = l.language_code;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT CONCAT(title_key, '-', ordering)) AS distinct_associations,
# MAGIC     COUNT(DISTINCT title_key) AS distinct_titles,
# MAGIC     COUNT(DISTINCT region_key) AS regions_referenced,
# MAGIC     COUNT(DISTINCT language_key) AS languages_referenced,
# MAGIC     SUM(CASE WHEN region_key IS NULL THEN 1 ELSE 0 END) AS missing_region_keys,
# MAGIC     SUM(CASE WHEN language_key IS NULL THEN 1 ELSE 0 END) AS missing_language_keys
# MAGIC FROM imdb_dev.gold.bridge_title_akas;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE imdb_dev.gold.fact_episode
# MAGIC COMMENT 'Episode fact table containing IMDb episode-to-series relationships. Grain: one record per episode title.'
# MAGIC AS
# MAGIC SELECT
# MAGIC     episode.title_key AS episode_title_key,
# MAGIC     parent.title_key AS parent_title_key,
# MAGIC     e.seasonNumber AS season_number,
# MAGIC     e.episodeNumber AS episode_number,
# MAGIC     CAST(e._load_date AS DATE) AS source_load_date,
# MAGIC     CURRENT_TIMESTAMP() AS gold_processed_at
# MAGIC
# MAGIC FROM imdb_dev.silver.slv_title_episode e
# MAGIC
# MAGIC INNER JOIN imdb_dev.gold.dim_title episode
# MAGIC     ON e.tconst = episode.tconst
# MAGIC
# MAGIC LEFT JOIN imdb_dev.gold.dim_title parent
# MAGIC     ON e.parentTconst = parent.tconst;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_episode_records,
# MAGIC     COUNT(DISTINCT episode_title_key) AS distinct_episodes,
# MAGIC     COUNT(DISTINCT parent_title_key) AS distinct_series,
# MAGIC     SUM(CASE WHEN parent_title_key IS NULL THEN 1 ELSE 0 END)
# MAGIC         AS missing_parent_keys,
# MAGIC     SUM(CASE WHEN season_number IS NULL THEN 1 ELSE 0 END)
# MAGIC         AS missing_season_numbers,
# MAGIC     SUM(CASE WHEN episode_number IS NULL THEN 1 ELSE 0 END)
# MAGIC         AS missing_episode_numbers
# MAGIC FROM imdb_dev.gold.fact_episode;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE imdb_dev.gold.fact_title_credits
# MAGIC COMMENT 'Title-person principal credits from IMDb. Grain: one title-person credit per source ordering.'
# MAGIC AS
# MAGIC SELECT
# MAGIC     t.title_key,
# MAGIC     n.name_key,
# MAGIC     p.ordering,
# MAGIC     p.category,
# MAGIC     p.job,
# MAGIC     p.characters,
# MAGIC     CAST(p._load_date AS DATE) AS source_load_date,
# MAGIC     CURRENT_TIMESTAMP() AS gold_processed_at
# MAGIC
# MAGIC FROM imdb_dev.silver.slv_title_principals p
# MAGIC
# MAGIC INNER JOIN imdb_dev.gold.dim_title t
# MAGIC     ON p.tconst = t.tconst
# MAGIC
# MAGIC INNER JOIN imdb_dev.gold.dim_name n
# MAGIC     ON p.nconst = n.nconst;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_credits,
# MAGIC     COUNT(DISTINCT title_key) AS distinct_titles,
# MAGIC     COUNT(DISTINCT name_key) AS distinct_people,
# MAGIC     COUNT(DISTINCT category) AS distinct_categories,
# MAGIC     COUNT(DISTINCT CONCAT(title_key, '-', name_key, '-', ordering))
# MAGIC         AS distinct_credit_grain,
# MAGIC     SUM(CASE WHEN title_key IS NULL THEN 1 ELSE 0 END) AS missing_title_keys,
# MAGIC     SUM(CASE WHEN name_key IS NULL THEN 1 ELSE 0 END) AS missing_name_keys
# MAGIC FROM imdb_dev.gold.fact_title_credits;

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE TABLE imdb_dev.gold.bridge_title_crew
# MAGIC COMMENT 'Title-to-crew association table for IMDb directors and writers. Grain: one title-person-role association.'
# MAGIC AS
# MAGIC
# MAGIC WITH crew_expanded AS (
# MAGIC
# MAGIC     SELECT
# MAGIC         tconst,
# MAGIC         director_id AS nconst,
# MAGIC         'DIRECTOR' AS crew_role,
# MAGIC         _load_date
# MAGIC     FROM imdb_dev.silver.slv_title_crew
# MAGIC     LATERAL VIEW EXPLODE(directors) d AS director_id
# MAGIC
# MAGIC     UNION ALL
# MAGIC
# MAGIC     SELECT
# MAGIC         tconst,
# MAGIC         writer_id AS nconst,
# MAGIC         'WRITER' AS crew_role,
# MAGIC         _load_date
# MAGIC     FROM imdb_dev.silver.slv_title_crew
# MAGIC     LATERAL VIEW EXPLODE(writers) w AS writer_id
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     t.title_key,
# MAGIC     n.name_key,
# MAGIC     c.crew_role,
# MAGIC     CAST(c._load_date AS DATE) AS source_load_date,
# MAGIC     CURRENT_TIMESTAMP() AS gold_processed_at
# MAGIC
# MAGIC FROM crew_expanded c
# MAGIC
# MAGIC INNER JOIN imdb_dev.gold.dim_title t
# MAGIC     ON c.tconst = t.tconst
# MAGIC
# MAGIC INNER JOIN imdb_dev.gold.dim_name n
# MAGIC     ON c.nconst = n.nconst;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT
# MAGIC     'bridge_title_akas' AS table_name,
# MAGIC     COUNT(*) AS total_records,
# MAGIC     COUNT(DISTINCT title_key) AS distinct_titles,
# MAGIC     SUM(CASE WHEN title_key IS NULL THEN 1 ELSE 0 END) AS null_keys
# MAGIC FROM imdb_dev.gold.bridge_title_akas
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'fact_episode',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT episode_title_key),
# MAGIC     SUM(CASE WHEN episode_title_key IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM imdb_dev.gold.fact_episode
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'fact_title_credits',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT title_key),
# MAGIC     SUM(CASE WHEN title_key IS NULL OR name_key IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM imdb_dev.gold.fact_title_credits
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT
# MAGIC     'bridge_title_crew',
# MAGIC     COUNT(*),
# MAGIC     COUNT(DISTINCT title_key),
# MAGIC     SUM(CASE WHEN title_key IS NULL OR name_key IS NULL THEN 1 ELSE 0 END)
# MAGIC FROM imdb_dev.gold.bridge_title_crew;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'bridge_title_akas' AS table_name, COUNT(*) AS duplicate_groups
# MAGIC FROM (
# MAGIC     SELECT title_key, ordering
# MAGIC     FROM imdb_dev.gold.bridge_title_akas
# MAGIC     GROUP BY title_key, ordering
# MAGIC     HAVING COUNT(*) > 1
# MAGIC )
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'fact_episode', COUNT(*)
# MAGIC FROM (
# MAGIC     SELECT episode_title_key
# MAGIC     FROM imdb_dev.gold.fact_episode
# MAGIC     GROUP BY episode_title_key
# MAGIC     HAVING COUNT(*) > 1
# MAGIC )
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'fact_title_credits', COUNT(*)
# MAGIC FROM (
# MAGIC     SELECT title_key, name_key, ordering
# MAGIC     FROM imdb_dev.gold.fact_title_credits
# MAGIC     GROUP BY title_key, name_key, ordering
# MAGIC     HAVING COUNT(*) > 1
# MAGIC )
# MAGIC
# MAGIC UNION ALL
# MAGIC
# MAGIC SELECT 'bridge_title_crew', COUNT(*)
# MAGIC FROM (
# MAGIC     SELECT title_key, name_key, crew_role
# MAGIC     FROM imdb_dev.gold.bridge_title_crew
# MAGIC     GROUP BY title_key, name_key, crew_role
# MAGIC     HAVING COUNT(*) > 1
# MAGIC );

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE OR REPLACE VIEW imdb_dev.gold.vw_catalog_overview
# MAGIC COMMENT 'Application-facing catalog view with title metadata, alternative-title counts, and episode counts.'
# MAGIC AS
# MAGIC
# MAGIC WITH aka_counts AS (
# MAGIC     SELECT
# MAGIC         title_key,
# MAGIC         COUNT(*) AS alternative_title_count,
# MAGIC         COUNT(DISTINCT region_key) AS region_count,
# MAGIC         COUNT(DISTINCT language_key) AS language_count
# MAGIC     FROM imdb_dev.gold.bridge_title_akas
# MAGIC     GROUP BY title_key
# MAGIC ),
# MAGIC
# MAGIC episode_counts AS (
# MAGIC     SELECT
# MAGIC         parent_title_key,
# MAGIC         COUNT(*) AS episode_count
# MAGIC     FROM imdb_dev.gold.fact_episode
# MAGIC     WHERE parent_title_key IS NOT NULL
# MAGIC     GROUP BY parent_title_key
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     t.title_key,
# MAGIC     t.tconst,
# MAGIC     t.primary_title,
# MAGIC     t.original_title,
# MAGIC     t.title_type,
# MAGIC     t.start_year,
# MAGIC     t.end_year,
# MAGIC     t.runtime_minutes,
# MAGIC     t.is_adult,
# MAGIC
# MAGIC     COALESCE(a.alternative_title_count, 0) AS alternative_title_count,
# MAGIC     COALESCE(a.region_count, 0) AS region_count,
# MAGIC     COALESCE(a.language_count, 0) AS language_count,
# MAGIC     COALESCE(e.episode_count, 0) AS episode_count
# MAGIC
# MAGIC FROM imdb_dev.gold.dim_title t
# MAGIC
# MAGIC LEFT JOIN aka_counts a
# MAGIC     ON t.title_key = a.title_key
# MAGIC
# MAGIC LEFT JOIN episode_counts e
# MAGIC     ON t.title_key = e.parent_title_key;

# COMMAND ----------

# MAGIC
# MAGIC %sql
# MAGIC -- ============================================================
# MAGIC -- 1. LOCALIZATION COVERAGE
# MAGIC -- Grain: One region-language combination
# MAGIC -- ============================================================
# MAGIC
# MAGIC CREATE OR REPLACE VIEW imdb_dev.gold.vw_localization_coverage
# MAGIC COMMENT 'Regional and language coverage of IMDb alternative titles.'
# MAGIC AS
# MAGIC SELECT
# MAGIC     COALESCE(r.region_code, 'UNKNOWN') AS region_code,
# MAGIC     COALESCE(l.language_code, 'UNKNOWN') AS language_code,
# MAGIC
# MAGIC     COUNT(*) AS alternative_title_records,
# MAGIC     COUNT(DISTINCT a.title_key) AS distinct_titles,
# MAGIC     SUM(CASE WHEN a.is_original_title = 1 THEN 1 ELSE 0 END)
# MAGIC         AS original_title_records
# MAGIC
# MAGIC FROM imdb_dev.gold.bridge_title_akas a
# MAGIC
# MAGIC LEFT JOIN imdb_dev.gold.dim_region r
# MAGIC     ON a.region_key = r.region_key
# MAGIC
# MAGIC LEFT JOIN imdb_dev.gold.dim_language l
# MAGIC     ON a.language_key = l.language_key
# MAGIC
# MAGIC GROUP BY
# MAGIC     COALESCE(r.region_code, 'UNKNOWN'),
# MAGIC     COALESCE(l.language_code, 'UNKNOWN');
# MAGIC
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- 2. TALENT INSIGHTS
# MAGIC -- Grain: One person
# MAGIC -- ============================================================
# MAGIC
# MAGIC CREATE OR REPLACE VIEW imdb_dev.gold.vw_talent_insights
# MAGIC COMMENT 'Person-level talent intelligence including principal credits, crew roles, associated titles and ratings.'
# MAGIC AS
# MAGIC
# MAGIC WITH principal_metrics AS (
# MAGIC     SELECT
# MAGIC         name_key,
# MAGIC         COUNT(*) AS total_principal_credits,
# MAGIC         COUNT(DISTINCT title_key) AS principal_titles,
# MAGIC         COUNT(DISTINCT category) AS distinct_credit_categories
# MAGIC     FROM imdb_dev.gold.fact_title_credits
# MAGIC     GROUP BY name_key
# MAGIC ),
# MAGIC
# MAGIC crew_metrics AS (
# MAGIC     SELECT
# MAGIC         name_key,
# MAGIC         COUNT(DISTINCT CASE
# MAGIC             WHEN crew_role = 'DIRECTOR' THEN title_key
# MAGIC         END) AS directed_titles,
# MAGIC         COUNT(DISTINCT CASE
# MAGIC             WHEN crew_role = 'WRITER' THEN title_key
# MAGIC         END) AS written_titles
# MAGIC     FROM imdb_dev.gold.bridge_title_crew
# MAGIC     GROUP BY name_key
# MAGIC ),
# MAGIC
# MAGIC person_title_associations AS (
# MAGIC     SELECT DISTINCT name_key, title_key
# MAGIC     FROM imdb_dev.gold.fact_title_credits
# MAGIC
# MAGIC     UNION
# MAGIC
# MAGIC     SELECT DISTINCT name_key, title_key
# MAGIC     FROM imdb_dev.gold.bridge_title_crew
# MAGIC ),
# MAGIC
# MAGIC latest_ratings AS (
# MAGIC     SELECT
# MAGIC         title_key,
# MAGIC         average_rating
# MAGIC     FROM (
# MAGIC         SELECT
# MAGIC             title_key,
# MAGIC             average_rating,
# MAGIC             ROW_NUMBER() OVER (
# MAGIC                 PARTITION BY title_key
# MAGIC                 ORDER BY snapshot_date DESC
# MAGIC             ) AS rn
# MAGIC         FROM imdb_dev.gold.fact_title_ratings
# MAGIC     )
# MAGIC     WHERE rn = 1
# MAGIC ),
# MAGIC
# MAGIC person_rating_metrics AS (
# MAGIC     SELECT
# MAGIC         p.name_key,
# MAGIC         COUNT(DISTINCT p.title_key) AS rated_associated_titles,
# MAGIC         ROUND(AVG(r.average_rating), 2) AS avg_associated_title_rating
# MAGIC     FROM person_title_associations p
# MAGIC     INNER JOIN latest_ratings r
# MAGIC         ON p.title_key = r.title_key
# MAGIC     GROUP BY p.name_key
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     n.name_key,
# MAGIC     n.nconst,
# MAGIC     n.primary_name,
# MAGIC     n.birth_year,
# MAGIC     n.death_year,
# MAGIC     n.primary_profession,
# MAGIC
# MAGIC     COALESCE(p.total_principal_credits, 0)
# MAGIC         AS total_principal_credits,
# MAGIC
# MAGIC     COALESCE(p.principal_titles, 0)
# MAGIC         AS principal_titles,
# MAGIC
# MAGIC     COALESCE(p.distinct_credit_categories, 0)
# MAGIC         AS distinct_credit_categories,
# MAGIC
# MAGIC     COALESCE(c.directed_titles, 0)
# MAGIC         AS directed_titles,
# MAGIC
# MAGIC     COALESCE(c.written_titles, 0)
# MAGIC         AS written_titles,
# MAGIC
# MAGIC     COALESCE(p.principal_titles, 0)
# MAGIC         + COALESCE(c.directed_titles, 0)
# MAGIC         + COALESCE(c.written_titles, 0)
# MAGIC         AS total_role_title_associations,
# MAGIC
# MAGIC     COALESCE(r.rated_associated_titles, 0)
# MAGIC         AS rated_associated_titles,
# MAGIC
# MAGIC     r.avg_associated_title_rating
# MAGIC
# MAGIC FROM imdb_dev.gold.dim_name n
# MAGIC
# MAGIC LEFT JOIN principal_metrics p
# MAGIC     ON n.name_key = p.name_key
# MAGIC
# MAGIC LEFT JOIN crew_metrics c
# MAGIC     ON n.name_key = c.name_key
# MAGIC
# MAGIC LEFT JOIN person_rating_metrics r
# MAGIC     ON n.name_key = r.name_key;
# MAGIC
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- 3. CONSOLIDATED TITLE INTELLIGENCE
# MAGIC -- Grain: One title
# MAGIC -- ============================================================
# MAGIC
# MAGIC CREATE OR REPLACE VIEW imdb_dev.gold.vw_title_intelligence
# MAGIC COMMENT 'Consolidated title-level application dataset combining performance, catalog, localization and talent metrics.'
# MAGIC AS
# MAGIC
# MAGIC WITH latest_ratings AS (
# MAGIC     SELECT
# MAGIC         title_key,
# MAGIC         snapshot_date,
# MAGIC         average_rating,
# MAGIC         num_votes
# MAGIC     FROM (
# MAGIC         SELECT
# MAGIC             title_key,
# MAGIC             snapshot_date,
# MAGIC             average_rating,
# MAGIC             num_votes,
# MAGIC             ROW_NUMBER() OVER (
# MAGIC                 PARTITION BY title_key
# MAGIC                 ORDER BY snapshot_date DESC
# MAGIC             ) AS rn
# MAGIC         FROM imdb_dev.gold.fact_title_ratings
# MAGIC     )
# MAGIC     WHERE rn = 1
# MAGIC ),
# MAGIC
# MAGIC principal_metrics AS (
# MAGIC     SELECT
# MAGIC         title_key,
# MAGIC         COUNT(DISTINCT name_key) AS principal_people_count
# MAGIC     FROM imdb_dev.gold.fact_title_credits
# MAGIC     GROUP BY title_key
# MAGIC ),
# MAGIC
# MAGIC crew_metrics AS (
# MAGIC     SELECT
# MAGIC         title_key,
# MAGIC         COUNT(DISTINCT CASE
# MAGIC             WHEN crew_role = 'DIRECTOR' THEN name_key
# MAGIC         END) AS director_count,
# MAGIC         COUNT(DISTINCT CASE
# MAGIC             WHEN crew_role = 'WRITER' THEN name_key
# MAGIC         END) AS writer_count
# MAGIC     FROM imdb_dev.gold.bridge_title_crew
# MAGIC     GROUP BY title_key
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     t.title_key,
# MAGIC     t.tconst,
# MAGIC     t.primary_title,
# MAGIC     t.original_title,
# MAGIC     t.title_type,
# MAGIC     t.start_year,
# MAGIC     t.end_year,
# MAGIC     t.runtime_minutes,
# MAGIC     t.is_adult,
# MAGIC
# MAGIC     r.snapshot_date,
# MAGIC     r.average_rating,
# MAGIC     r.num_votes,
# MAGIC
# MAGIC     CASE
# MAGIC         WHEN r.num_votes >= 10000 AND r.average_rating >= 8.0
# MAGIC             THEN 'Highly Rated'
# MAGIC         WHEN r.num_votes >= 10000 AND r.average_rating >= 7.0
# MAGIC             THEN 'Well Rated'
# MAGIC         WHEN r.num_votes >= 10000
# MAGIC             THEN 'Established Rating'
# MAGIC         WHEN r.num_votes IS NOT NULL
# MAGIC             THEN 'Limited Voting'
# MAGIC         ELSE 'Not Rated'
# MAGIC     END AS performance_category,
# MAGIC
# MAGIC     COALESCE(c.alternative_title_count, 0)
# MAGIC         AS alternative_title_count,
# MAGIC
# MAGIC     COALESCE(c.region_count, 0)
# MAGIC         AS region_count,
# MAGIC
# MAGIC     COALESCE(c.language_count, 0)
# MAGIC         AS language_count,
# MAGIC
# MAGIC     COALESCE(c.episode_count, 0)
# MAGIC         AS episode_count,
# MAGIC
# MAGIC     COALESCE(p.principal_people_count, 0)
# MAGIC         AS principal_people_count,
# MAGIC
# MAGIC     COALESCE(cr.director_count, 0)
# MAGIC         AS director_count,
# MAGIC
# MAGIC     COALESCE(cr.writer_count, 0)
# MAGIC         AS writer_count
# MAGIC
# MAGIC FROM imdb_dev.gold.dim_title t
# MAGIC
# MAGIC LEFT JOIN latest_ratings r
# MAGIC     ON t.title_key = r.title_key
# MAGIC
# MAGIC LEFT JOIN imdb_dev.gold.vw_catalog_overview c
# MAGIC     ON t.title_key = c.title_key
# MAGIC
# MAGIC LEFT JOIN principal_metrics p
# MAGIC     ON t.title_key = p.title_key
# MAGIC
# MAGIC LEFT JOIN crew_metrics cr
# MAGIC     ON t.title_key = cr.title_key;
# MAGIC
# MAGIC
# MAGIC -- ============================================================
# MAGIC -- 4. PLATFORM OVERVIEW
# MAGIC -- Grain: One row, homepage KPIs
# MAGIC -- ============================================================
# MAGIC
# MAGIC CREATE OR REPLACE VIEW imdb_dev.gold.vw_platform_overview
# MAGIC COMMENT 'High-level KPIs for the IMDb Content Intelligence Platform homepage.'
# MAGIC AS
# MAGIC
# MAGIC WITH title_metrics AS (
# MAGIC     SELECT
# MAGIC         COUNT(*) AS total_titles,
# MAGIC         COUNT(DISTINCT title_type) AS title_types
# MAGIC     FROM imdb_dev.gold.dim_title
# MAGIC ),
# MAGIC
# MAGIC rating_metrics AS (
# MAGIC     SELECT
# MAGIC         COUNT(*) AS rated_titles,
# MAGIC         ROUND(AVG(average_rating), 2) AS overall_average_rating,
# MAGIC         SUM(num_votes) AS total_votes,
# MAGIC         COUNT(CASE
# MAGIC             WHEN num_votes >= 10000 AND average_rating >= 8.0
# MAGIC             THEN 1
# MAGIC         END) AS highly_rated_titles
# MAGIC     FROM (
# MAGIC         SELECT
# MAGIC             title_key,
# MAGIC             average_rating,
# MAGIC             num_votes,
# MAGIC             ROW_NUMBER() OVER (
# MAGIC                 PARTITION BY title_key
# MAGIC                 ORDER BY snapshot_date DESC
# MAGIC             ) AS rn
# MAGIC         FROM imdb_dev.gold.fact_title_ratings
# MAGIC     )
# MAGIC     WHERE rn = 1
# MAGIC ),
# MAGIC
# MAGIC talent_metrics AS (
# MAGIC     SELECT
# MAGIC         COUNT(*) AS total_people
# MAGIC     FROM imdb_dev.gold.dim_name
# MAGIC ),
# MAGIC
# MAGIC episode_metrics AS (
# MAGIC     SELECT
# MAGIC         COUNT(*) AS total_episodes
# MAGIC     FROM imdb_dev.gold.fact_episode
# MAGIC ),
# MAGIC
# MAGIC localization_metrics AS (
# MAGIC     SELECT
# MAGIC         COUNT(*) AS alternative_title_records,
# MAGIC         COUNT(DISTINCT region_key) AS regions_covered,
# MAGIC         COUNT(DISTINCT language_key) AS languages_covered
# MAGIC     FROM imdb_dev.gold.bridge_title_akas
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     t.total_titles,
# MAGIC     t.title_types,
# MAGIC     r.rated_titles,
# MAGIC     r.overall_average_rating,
# MAGIC     r.total_votes,
# MAGIC     r.highly_rated_titles,
# MAGIC     n.total_people,
# MAGIC     e.total_episodes,
# MAGIC     a.alternative_title_records,
# MAGIC     a.regions_covered,
# MAGIC     a.languages_covered
# MAGIC
# MAGIC FROM title_metrics t
# MAGIC CROSS JOIN rating_metrics r
# MAGIC CROSS JOIN talent_metrics n
# MAGIC CROSS JOIN episode_metrics e
# MAGIC CROSS JOIN localization_metrics a;
# MAGIC