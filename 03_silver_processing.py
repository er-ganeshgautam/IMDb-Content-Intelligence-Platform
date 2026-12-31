# Databricks notebook source

import re
from datetime import date
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ==========================================
# Pipeline parameters
# ==========================================

dbutils.widgets.text("catalog", "imdb_dev")
dbutils.widgets.text("load_date", "2026-12-31")

catalog = dbutils.widgets.get("catalog").strip()
load_date = dbutils.widgets.get("load_date").strip()

assert re.fullmatch(r"[a-z][a-z0-9_]*", catalog)
date.fromisoformat(load_date)

# ==========================================
# Layer configuration
# ==========================================

bronze_schema = "bronze"
silver_schema = "silver"
quarantine_schema = "quarantine"

bronze_database = f"{catalog}.{bronze_schema}"
silver_database = f"{catalog}.{silver_schema}"
quarantine_database = f"{catalog}.{quarantine_schema}"

print("Catalog:", catalog)
print("Snapshot:", load_date)
print("Bronze:", bronze_database)
print("Silver:", silver_database)
print("Quarantine:", quarantine_database)


# COMMAND ----------


from pyspark.sql import functions as F
from pyspark.sql.window import Window

source_table = f"{catalog}.bronze.brz_title_basics"

bronze_df = (
    spark.table(source_table)
    .filter(F.col("_load_date") == load_date)
)

print("Bronze records:", f"{bronze_df.count():,}")


# COMMAND ----------


# Source columns to normalize
source_columns = [
    "tconst",
    "titleType",
    "primaryTitle",
    "originalTitle",
    "isAdult",
    "startYear",
    "endYear",
    "runtimeMinutes",
    "genres"
]

normalized_df = bronze_df

for column_name in source_columns:

    normalized_df = normalized_df.withColumn(
        column_name,
        F.when(
            F.col(column_name).isNull()
            | (F.trim(F.col(column_name)) == "")
            | (F.trim(F.col(column_name)) == r"\N"),
            F.lit(None)
        ).otherwise(F.trim(F.col(column_name)))
    )

display(normalized_df.limit(10))


# COMMAND ----------


typed_df = (
    normalized_df

    .withColumn(
        "isAdult",
        F.when(F.col("isAdult") == "1", F.lit(True))
         .when(F.col("isAdult") == "0", F.lit(False))
         .otherwise(F.lit(None).cast("boolean"))
    )

    .withColumn(
        "startYear",
        F.expr("try_cast(startYear AS INT)")
    )

    .withColumn(
        "endYear",
        F.expr("try_cast(endYear AS INT)")
    )

    .withColumn(
        "runtimeMinutes",
        F.expr("try_cast(runtimeMinutes AS INT)")
    )

    .withColumn(
        "genres",
        F.when(
            F.col("genres").isNotNull(),
            F.split(F.col("genres"), ",")
        ).otherwise(
            F.lit(None).cast("array<string>")
        )
    )
)

typed_df.printSchema()


# COMMAND ----------


# Re-read normalized fields for invalid numeric checks
# before type conversion information is lost.

invalid_conditions = [

    F.when(
        F.col("tconst").isNull(),
        F.lit("MISSING_TCONST")
    ),

    F.when(
        F.col("titleType").isNull(),
        F.lit("MISSING_TITLE_TYPE")
    ),

    F.when(
        F.col("primaryTitle").isNull(),
        F.lit("MISSING_PRIMARY_TITLE")
    ),

    F.when(
        F.col("isAdult").isNull(),
        F.lit("INVALID_IS_ADULT")
    ),

    F.when(
        F.col("startYear").isNull()
        & normalized_df.startYear.isNotNull(),
        F.lit("INVALID_START_YEAR")
    ),

    F.when(
        F.col("endYear").isNull()
        & normalized_df.endYear.isNotNull(),
        F.lit("INVALID_END_YEAR")
    ),

    F.when(
        F.col("runtimeMinutes").isNull()
        & normalized_df.runtimeMinutes.isNotNull(),
        F.lit("INVALID_RUNTIME")
    )
]

# Create quality reason array
quality_df = typed_df.withColumn(
    "_quality_reasons",
    F.filter(
        F.array(*invalid_conditions),
        lambda x: x.isNotNull()
    )
)

# Identify duplicate title identifiers within snapshot
duplicate_window = Window.partitionBy("tconst")

quality_df = quality_df.withColumn(
    "_duplicate_count",
    F.count("*").over(duplicate_window)
)

quality_df = quality_df.withColumn(
    "_quality_reasons",
    F.when(
        F.col("_duplicate_count") > 1,
        F.concat(
            F.col("_quality_reasons"),
            F.array(F.lit("DUPLICATE_TCONST"))
        )
    ).otherwise(F.col("_quality_reasons"))
)

# Split valid and invalid records
valid_df = quality_df.filter(
    F.size("_quality_reasons") == 0
)

quarantine_df = quality_df.filter(
    F.size("_quality_reasons") > 0
)


# COMMAND ----------


silver_df = (
    valid_df
    .drop("_quality_reasons", "_duplicate_count")
)

quarantine_output = (
    quarantine_df
    .withColumn(
        "_quarantine_reason",
        F.concat_ws("|", F.col("_quality_reasons"))
    )
    .withColumn(
        "_quarantined_at",
        F.current_timestamp()
    )
    .drop("_quality_reasons", "_duplicate_count")
)

print("Valid records:", f"{silver_df.count():,}")
print("Quarantined records:", f"{quarantine_output.count():,}")


# COMMAND ----------


def write_snapshot(
    df,
    target_table,
    load_date
):

    exists = spark.catalog.tableExists(target_table)

    if exists:

        (
            df.write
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
            df.write
            .format("delta")
            .mode("append")
            .partitionBy("_load_date")
            .saveAsTable(target_table)
        )

    print(f"Written: {target_table}")


silver_table = f"{catalog}.silver.slv_title_basics"

quarantine_table = (
    f"{catalog}.quarantine.qtn_title_basics"
)

write_snapshot(
    silver_df,
    silver_table,
    load_date
)

write_snapshot(
    quarantine_output,
    quarantine_table,
    load_date
)


# COMMAND ----------


bronze_count = bronze_df.count()

silver_count = (
    spark.table(silver_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

quarantine_count = (
    spark.table(quarantine_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

print("BRONZE:", f"{bronze_count:,}")
print("SILVER:", f"{silver_count:,}")
print("QUARANTINE:", f"{quarantine_count:,}")

print(
    "RECONCILIATION:",
    "PASSED"
    if bronze_count == silver_count + quarantine_count
    else "FAILED"
)


# COMMAND ----------


from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Source and target tables
bronze_table = "imdb_dev.bronze.brz_title_ratings"
silver_table = "imdb_dev.silver.slv_title_ratings"
quarantine_table = "imdb_dev.quarantine.qtn_title_ratings"

# Read only the current snapshot
ratings_raw = (
    spark.table(bronze_table)
    .filter(F.col("_load_date") == load_date)
)

# Normalize values and apply appropriate data types
ratings = (
    ratings_raw
    .withColumn("tconst", F.trim(F.col("tconst")))
    .withColumn(
        "averageRating",
        F.expr("try_cast(averageRating AS DECIMAL(3,1))")
    )
    .withColumn(
        "numVotes",
        F.expr("try_cast(numVotes AS BIGINT)")
    )
)

# Identify duplicate title identifiers within this snapshot
duplicate_window = (
    Window
    .partitionBy("_load_date", "tconst")
    .orderBy("_ingested_at", "_source_file")
)

ratings = ratings.withColumn(
    "_duplicate_rank",
    F.row_number().over(duplicate_window)
)

# Assign explicit quarantine reasons
ratings_checked = ratings.withColumn(
    "_quarantine_reason",
    F.concat_ws(
        "; ",
        F.when(
            F.col("tconst").isNull() | (F.col("tconst") == ""),
            F.lit("missing_tconst")
        ),
        F.when(
            F.col("averageRating").isNull(),
            F.lit("invalid_or_missing_averageRating")
        ),
        F.when(
            (F.col("averageRating") < 0) |
            (F.col("averageRating") > 10),
            F.lit("averageRating_out_of_range")
        ),
        F.when(
            F.col("numVotes").isNull(),
            F.lit("invalid_or_missing_numVotes")
        ),
        F.when(
            F.col("numVotes") < 0,
            F.lit("negative_numVotes")
        ),
        F.when(
            (F.col("tconst").isNotNull()) &
            (F.col("_duplicate_rank") > 1),
            F.lit("duplicate_tconst")
        )
    )
)

# Split valid records and quarantined records
silver_df = (
    ratings_checked
    .filter(F.col("_quarantine_reason") == "")
    .drop("_duplicate_rank", "_quarantine_reason")
)

quarantine_df = (
    ratings_checked
    .filter(F.col("_quarantine_reason") != "")
    .drop("_duplicate_rank")
)

# Write one snapshot at a time, replacing that date on reruns
def write_snapshot(df, table_name):
    if spark.catalog.tableExists(table_name):
        (
            df.write
            .format("delta")
            .mode("overwrite")
            .option("replaceWhere", f"_load_date = '{load_date}'")
            .saveAsTable(table_name)
        )
    else:
        (
            df.write
            .format("delta")
            .mode("append")
            .partitionBy("_load_date")
            .saveAsTable(table_name)
        )

write_snapshot(silver_df, silver_table)
write_snapshot(quarantine_df, quarantine_table)

print("title.ratings Silver processing completed.")


# COMMAND ----------


bronze_count = (
    spark.table(bronze_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

silver_count = (
    spark.table(silver_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

quarantine_count = (
    spark.table(quarantine_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

print(f"BRONZE: {bronze_count:,}")
print(f"SILVER: {silver_count:,}")
print(f"QUARANTINE: {quarantine_count:,}")

if bronze_count == silver_count + quarantine_count:
    print("RECONCILIATION: PASSED")
else:
    print("RECONCILIATION: FAILED")


# COMMAND ----------


display(
    spark.table(quarantine_table)
    .filter(F.col("_load_date") == load_date)
    .groupBy("_quarantine_reason")
    .count()
    .orderBy(F.desc("count"))
)


# COMMAND ----------


from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze_table = "imdb_dev.bronze.brz_title_crew"
silver_table = "imdb_dev.silver.slv_title_crew"
quarantine_table = "imdb_dev.quarantine.qtn_title_crew"

# Read current snapshot
crew_raw = (
    spark.table(bronze_table)
    .filter(F.col("_load_date") == load_date)
)

# Clean and convert source fields
crew = (
    crew_raw
    .withColumn("tconst", F.trim(F.col("tconst")))
    .withColumn(
        "directors",
        F.when(
            F.col("directors").isNull() |
            (F.trim(F.col("directors")) == r"\N"),
            F.lit(None).cast("array<string>")
        ).otherwise(
            F.split(F.trim(F.col("directors")), ",")
        )
    )
    .withColumn(
        "writers",
        F.when(
            F.col("writers").isNull() |
            (F.trim(F.col("writers")) == r"\N"),
            F.lit(None).cast("array<string>")
        ).otherwise(
            F.split(F.trim(F.col("writers")), ",")
        )
    )
)

# Identify duplicates deterministically
duplicate_window = (
    Window
    .partitionBy("_load_date", "tconst")
    .orderBy(
        F.sha2(
            F.concat_ws(
                "|",
                F.coalesce(F.col("directors").cast("string"), F.lit("")),
                F.coalesce(F.col("writers").cast("string"), F.lit(""))
            ),
            256
        )
    )
)

crew = crew.withColumn(
    "_duplicate_rank",
    F.row_number().over(duplicate_window)
)

# Identify invalid IDs inside the arrays
crew_checked = crew.withColumn(
    "_quarantine_reason",
    F.concat_ws(
        "; ",
        F.when(
            F.col("tconst").isNull() |
            (~F.col("tconst").rlike("^tt[0-9]+$")),
            F.lit("invalid_tconst")
        ),
        F.when(
            F.expr("""
                exists(directors, x -> NOT (x RLIKE '^nm[0-9]+$'))
            """),
            F.lit("invalid_director_id")
        ),
        F.when(
            F.expr("""
                exists(writers, x -> NOT (x RLIKE '^nm[0-9]+$'))
            """),
            F.lit("invalid_writer_id")
        ),
        F.when(
            F.col("_duplicate_rank") > 1,
            F.lit("duplicate_tconst")
        )
    )
)

# Separate valid and invalid records
silver_df = (
    crew_checked
    .filter(F.col("_quarantine_reason") == "")
    .drop("_duplicate_rank", "_quarantine_reason")
)

quarantine_df = (
    crew_checked
    .filter(F.col("_quarantine_reason") != "")
    .drop("_duplicate_rank")
)

# Write snapshot using the helper from the previous step
write_snapshot(silver_df, silver_table)
write_snapshot(quarantine_df, quarantine_table)

print("title.crew Silver processing completed.")


# COMMAND ----------


bronze_count = (
    spark.table(bronze_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

silver_count = (
    spark.table(silver_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

quarantine_count = (
    spark.table(quarantine_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

print(f"BRONZE: {bronze_count:,}")
print(f"SILVER: {silver_count:,}")
print(f"QUARANTINE: {quarantine_count:,}")

print(
    "RECONCILIATION: PASSED"
    if bronze_count == silver_count + quarantine_count
    else "RECONCILIATION: FAILED"
)


# COMMAND ----------

display(
    spark.table(silver_table)
    .filter(F.col("_load_date") == load_date)
    .select("tconst", "directors", "writers")
    .limit(10)
)

# COMMAND ----------


from pyspark.sql import functions as F
from pyspark.sql.window import Window

bronze_table = "imdb_dev.bronze.brz_title_episode"
silver_table = "imdb_dev.silver.slv_title_episode"
quarantine_table = "imdb_dev.quarantine.qtn_title_episode"

# Read current snapshot
episode_raw = (
    spark.table(bronze_table)
    .filter(F.col("_load_date") == load_date)
)

# Clean and cast fields
episode = (
    episode_raw
    .withColumn("tconst", F.trim(F.col("tconst")))
    .withColumn("parentTconst", F.trim(F.col("parentTconst")))
    .withColumn(
        "seasonNumber",
        F.expr("try_cast(seasonNumber AS INT)")
    )
    .withColumn(
        "episodeNumber",
        F.expr("try_cast(episodeNumber AS INT)")
    )
)

# Identify duplicate episode IDs
duplicate_window = (
    Window
    .partitionBy("_load_date", "tconst")
    .orderBy(
        F.col("parentTconst"),
        F.col("seasonNumber"),
        F.col("episodeNumber")
    )
)

episode = episode.withColumn(
    "_duplicate_rank",
    F.row_number().over(duplicate_window)
)

# Apply data quality rules
episode_checked = episode.withColumn(
    "_quarantine_reason",
    F.concat_ws(
        "; ",
        F.when(
            F.col("tconst").isNull() |
            (~F.col("tconst").rlike("^tt[0-9]+$")),
            F.lit("invalid_tconst")
        ),
        F.when(
            F.col("parentTconst").isNull() |
            (~F.col("parentTconst").rlike("^tt[0-9]+$")),
            F.lit("invalid_parentTconst")
        ),
        F.when(
            F.col("seasonNumber") < 0,
            F.lit("negative_seasonNumber")
        ),
        F.when(
            F.col("episodeNumber") < 0,
            F.lit("negative_episodeNumber")
        ),
        F.when(
            F.col("_duplicate_rank") > 1,
            F.lit("duplicate_tconst")
        )
    )
)

# Separate valid and quarantined records
silver_df = (
    episode_checked
    .filter(F.col("_quarantine_reason") == "")
    .drop("_duplicate_rank", "_quarantine_reason")
)

quarantine_df = (
    episode_checked
    .filter(F.col("_quarantine_reason") != "")
    .drop("_duplicate_rank")
)

# Write snapshot
write_snapshot(silver_df, silver_table)
write_snapshot(quarantine_df, quarantine_table)

print("title.episode Silver processing completed.")


# COMMAND ----------


bronze_count = (
    spark.table(bronze_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

silver_count = (
    spark.table(silver_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

quarantine_count = (
    spark.table(quarantine_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

print(f"BRONZE: {bronze_count:,}")
print(f"SILVER: {silver_count:,}")
print(f"QUARANTINE: {quarantine_count:,}")

print(
    "RECONCILIATION: PASSED"
    if bronze_count == silver_count + quarantine_count
    else "RECONCILIATION: FAILED"
)


# COMMAND ----------

display(
    spark.table(silver_table)
    .filter(F.col("_load_date") == load_date)
    .select(
        "tconst",
        "parentTconst",
        "seasonNumber",
        "episodeNumber"
    )
    .limit(10)
)

# COMMAND ----------


from pyspark.sql import functions as F

bronze_table = "imdb_dev.bronze.brz_title_principals"
silver_table = "imdb_dev.silver.slv_title_principals"
quarantine_table = "imdb_dev.quarantine.qtn_title_principals"

# Read current snapshot
principals_raw = (
    spark.table(bronze_table)
    .filter(F.col("_load_date") == load_date)
)

# Clean and cast fields
principals = (
    principals_raw
    .withColumn("tconst", F.trim(F.col("tconst")))
    .withColumn("nconst", F.trim(F.col("nconst")))
    .withColumn("category", F.trim(F.col("category")))
    .withColumn("job", F.trim(F.col("job")))
    .withColumn("characters", F.trim(F.col("characters")))
    .withColumn(
        "ordering",
        F.expr("try_cast(ordering AS INT)")
    )
)

# Identify duplicate (tconst, ordering) combinations
duplicate_keys = (
    principals
    .groupBy("tconst", "ordering")
    .count()
    .filter(F.col("count") > 1)
    .select("tconst", "ordering")
    .withColumn("_is_duplicate", F.lit(True))
)

principals = principals.join(
    F.broadcast(duplicate_keys),
    on=["tconst", "ordering"],
    how="left"
)

# Apply data quality rules
principals_checked = principals.withColumn(
    "_quarantine_reason",
    F.concat_ws(
        "; ",
        F.when(
            F.col("tconst").isNull() |
            (~F.col("tconst").rlike("^tt[0-9]+$")),
            F.lit("invalid_tconst")
        ),
        F.when(
            F.col("nconst").isNull() |
            (~F.col("nconst").rlike("^nm[0-9]+$")),
            F.lit("invalid_nconst")
        ),
        F.when(
            F.col("ordering").isNull() |
            (F.col("ordering") <= 0),
            F.lit("invalid_ordering")
        ),
        F.when(
            F.col("category").isNull() |
            (F.col("category") == ""),
            F.lit("missing_category")
        ),
        F.when(
            F.col("_is_duplicate") == True,
            F.lit("duplicate_tconst_ordering")
        )
    )
)

# Split valid and quarantined records
silver_df = (
    principals_checked
    .filter(F.col("_quarantine_reason") == "")
    .drop("_is_duplicate", "_quarantine_reason")
)

quarantine_df = (
    principals_checked
    .filter(F.col("_quarantine_reason") != "")
    .drop("_is_duplicate")
)

# Write snapshot
write_snapshot(silver_df, silver_table)
write_snapshot(quarantine_df, quarantine_table)

print("title.principals Silver processing completed.")


# COMMAND ----------


bronze_count = (
    spark.table(bronze_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

silver_count = (
    spark.table(silver_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

quarantine_count = (
    spark.table(quarantine_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

print(f"BRONZE: {bronze_count:,}")
print(f"SILVER: {silver_count:,}")
print(f"QUARANTINE: {quarantine_count:,}")

print(
    "RECONCILIATION: PASSED"
    if bronze_count == silver_count + quarantine_count
    else "RECONCILIATION: FAILED"
)


# COMMAND ----------

display(
    spark.table(silver_table)
    .filter(F.col("_load_date") == load_date)
    .select(
        "tconst",
        "ordering",
        "nconst",
        "category",
        "job",
        "characters"
    )
    .limit(10)
)

# COMMAND ----------


from pyspark.sql import functions as F

bronze_table = "imdb_dev.bronze.brz_title_akas"
silver_table = "imdb_dev.silver.slv_title_akas"
quarantine_table = "imdb_dev.quarantine.qtn_title_akas"

# Read current snapshot
akas_raw = (
    spark.table(bronze_table)
    .filter(F.col("_load_date") == load_date)
)

# Clean and cast source fields
akas = (
    akas_raw
    .withColumn("titleId", F.trim(F.col("titleId")))
    .withColumn("title", F.trim(F.col("title")))
    .withColumn("region", F.trim(F.col("region")))
    .withColumn("language", F.trim(F.col("language")))
    .withColumn(
        "ordering",
        F.expr("try_cast(ordering AS INT)")
    )
    .withColumn(
        "isOriginalTitle",
        F.expr("try_cast(isOriginalTitle AS INT)")
    )
)

# Convert comma-separated types and attributes into arrays
for column_name in ["types", "attributes"]:
    akas = akas.withColumn(
        column_name,
        F.when(
            F.col(column_name).isNull() |
            (F.trim(F.col(column_name)) == r"\N") |
            (F.trim(F.col(column_name)) == ""),
            F.lit(None).cast("array<string>")
        ).otherwise(
            F.split(F.trim(F.col(column_name)), ",")
        )
    )

# Identify duplicate titleId + ordering combinations
duplicate_keys = (
    akas
    .groupBy("titleId", "ordering")
    .count()
    .filter(F.col("count") > 1)
    .select("titleId", "ordering")
    .withColumn("_is_duplicate", F.lit(True))
)

akas = akas.join(
    duplicate_keys,
    on=["titleId", "ordering"],
    how="left"
)

# Apply data quality rules
akas_checked = akas.withColumn(
    "_quarantine_reason",
    F.concat_ws(
        "; ",
        F.when(
            F.col("titleId").isNull() |
            (~F.col("titleId").rlike("^tt[0-9]+$")),
            F.lit("invalid_titleId")
        ),
        F.when(
            F.col("ordering").isNull() |
            (F.col("ordering") <= 0),
            F.lit("invalid_ordering")
        ),
        F.when(
            F.col("title").isNull() |
            (F.col("title") == ""),
            F.lit("missing_title")
        ),
        F.when(
            F.col("isOriginalTitle").isNull() |
            (~F.col("isOriginalTitle").isin(0, 1)),
            F.lit("invalid_isOriginalTitle")
        ),
        F.when(
            F.col("_is_duplicate") == True,
            F.lit("duplicate_titleId_ordering")
        )
    )
)

# Split valid and quarantined records
silver_df = (
    akas_checked
    .filter(F.col("_quarantine_reason") == "")
    .drop("_is_duplicate", "_quarantine_reason")
)

quarantine_df = (
    akas_checked
    .filter(F.col("_quarantine_reason") != "")
    .drop("_is_duplicate")
)

# Write snapshot
write_snapshot(silver_df, silver_table)
write_snapshot(quarantine_df, quarantine_table)

print("title.akas Silver processing completed.")


# COMMAND ----------


bronze_count = (
    spark.table(bronze_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

silver_count = (
    spark.table(silver_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

quarantine_count = (
    spark.table(quarantine_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

print(f"BRONZE: {bronze_count:,}")
print(f"SILVER: {silver_count:,}")
print(f"QUARANTINE: {quarantine_count:,}")

print(
    "RECONCILIATION: PASSED"
    if bronze_count == silver_count + quarantine_count
    else "RECONCILIATION: FAILED"
)


# COMMAND ----------

display(
    spark.table(silver_table)
    .filter(F.col("_load_date") == load_date)
    .select(
        "titleId",
        "ordering",
        "title",
        "region",
        "language",
        "types",
        "attributes",
        "isOriginalTitle"
    )
    .limit(10)
)

# COMMAND ----------


from pyspark.sql import functions as F

bronze_table = "imdb_dev.bronze.brz_name_basics"
silver_table = "imdb_dev.silver.slv_name_basics"
quarantine_table = "imdb_dev.quarantine.qtn_name_basics"

# Read current snapshot
names_raw = (
    spark.table(bronze_table)
    .filter(F.col("_load_date") == load_date)
)

# Clean and cast columns
names = (
    names_raw
    .withColumn("nconst", F.trim(F.col("nconst")))
    .withColumn("primaryName", F.trim(F.col("primaryName")))
    .withColumn(
        "birthYear",
        F.expr("try_cast(birthYear AS INT)")
    )
    .withColumn(
        "deathYear",
        F.expr("try_cast(deathYear AS INT)")
    )
)

# Convert comma-separated values into arrays
for column_name in ["primaryProfession", "knownForTitles"]:
    names = names.withColumn(
        column_name,
        F.when(
            F.col(column_name).isNull() |
            (F.trim(F.col(column_name)) == r"\N") |
            (F.trim(F.col(column_name)) == ""),
            F.lit(None).cast("array<string>")
        ).otherwise(
            F.split(F.trim(F.col(column_name)), ",")
        )
    )

# Identify duplicate person IDs
duplicate_keys = (
    names
    .groupBy("nconst")
    .count()
    .filter(F.col("count") > 1)
    .select("nconst")
    .withColumn("_is_duplicate", F.lit(True))
)

names = names.join(
    duplicate_keys,
    on="nconst",
    how="left"
)

# Apply quality rules
names_checked = names.withColumn(
    "_quarantine_reason",
    F.concat_ws(
        "; ",
        F.when(
            F.col("nconst").isNull() |
            (~F.col("nconst").rlike("^nm[0-9]+$")),
            F.lit("invalid_nconst")
        ),
        F.when(
            F.col("primaryName").isNull() |
            (F.col("primaryName") == ""),
            F.lit("missing_primaryName")
        ),
        F.when(
            F.col("birthYear") < 0,
            F.lit("invalid_birthYear")
        ),
        F.when(
            F.col("deathYear") < 0,
            F.lit("invalid_deathYear")
        ),
        F.when(
            F.col("birthYear").isNotNull() &
            F.col("deathYear").isNotNull() &
            (F.col("birthYear") > F.col("deathYear")),
            F.lit("birthYear_after_deathYear")
        ),
        F.when(
            F.col("_is_duplicate") == True,
            F.lit("duplicate_nconst")
        )
    )
)

# Separate Silver and Quarantine
silver_df = (
    names_checked
    .filter(F.col("_quarantine_reason") == "")
    .drop("_is_duplicate", "_quarantine_reason")
)

quarantine_df = (
    names_checked
    .filter(F.col("_quarantine_reason") != "")
    .drop("_is_duplicate")
)

# Write snapshot
write_snapshot(silver_df, silver_table)
write_snapshot(quarantine_df, quarantine_table)

print("name.basics Silver processing completed.")


# COMMAND ----------


bronze_count = (
    spark.table(bronze_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

silver_count = (
    spark.table(silver_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

quarantine_count = (
    spark.table(quarantine_table)
    .filter(F.col("_load_date") == load_date)
    .count()
)

print(f"BRONZE: {bronze_count:,}")
print(f"SILVER: {silver_count:,}")
print(f"QUARANTINE: {quarantine_count:,}")

print(
    "RECONCILIATION: PASSED"
    if bronze_count == silver_count + quarantine_count
    else "RECONCILIATION: FAILED"
)


# COMMAND ----------

display(
    spark.table(silver_table)
    .filter(F.col("_load_date") == load_date)
    .select(
        "nconst",
        "primaryName",
        "birthYear",
        "deathYear",
        "primaryProfession",
        "knownForTitles"
    )
    .limit(10)
)

# COMMAND ----------


from pyspark.sql import functions as F

datasets = [
    ("title_basics", "brz_title_basics",
     "slv_title_basics", "qtn_title_basics"),

    ("title_ratings", "brz_title_ratings",
     "slv_title_ratings", "qtn_title_ratings"),

    ("title_crew", "brz_title_crew",
     "slv_title_crew", "qtn_title_crew"),

    ("title_episode", "brz_title_episode",
     "slv_title_episode", "qtn_title_episode"),

    ("title_principals", "brz_title_principals",
     "slv_title_principals", "qtn_title_principals"),

    ("title_akas", "brz_title_akas",
     "slv_title_akas", "qtn_title_akas"),

    ("name_basics", "brz_name_basics",
     "slv_name_basics", "qtn_name_basics")
]

audit_results = []

for dataset, bronze, silver, quarantine in datasets:

    bronze_count = (
        spark.table(f"imdb_dev.bronze.{bronze}")
        .filter(F.col("_load_date") == load_date)
        .count()
    )

    silver_count = (
        spark.table(f"imdb_dev.silver.{silver}")
        .filter(F.col("_load_date") == load_date)
        .count()
    )

    quarantine_count = (
        spark.table(f"imdb_dev.quarantine.{quarantine}")
        .filter(F.col("_load_date") == load_date)
        .count()
    )

    reconciliation = (
        "PASSED"
        if bronze_count == silver_count + quarantine_count
        else "FAILED"
    )

    audit_results.append((
        dataset,
        bronze_count,
        silver_count,
        quarantine_count,
        reconciliation
    ))

audit_df = spark.createDataFrame(
    audit_results,
    [
        "dataset",
        "bronze_records",
        "silver_records",
        "quarantine_records",
        "reconciliation"
    ]
)

display(audit_df.orderBy("dataset"))


# COMMAND ----------


display(
    audit_df.agg(
        F.sum("bronze_records").alias("total_bronze"),
        F.sum("silver_records").alias("total_silver"),
        F.sum("quarantine_records").alias("total_quarantine")
    )
)

failed_datasets = (
    audit_df
    .filter(F.col("reconciliation") == "FAILED")
    .count()
)

print(
    "OVERALL SILVER AUDIT: PASSED"
    if failed_datasets == 0
    else f"OVERALL SILVER AUDIT: FAILED ({failed_datasets} datasets)"
)


# COMMAND ----------

# MAGIC %md
# MAGIC Referential integrity validation

# COMMAND ----------


from pyspark.sql import functions as F

# Load current Silver snapshot
title_basics = (
    spark.table("imdb_dev.silver.slv_title_basics")
    .filter(F.col("_load_date") == load_date)
    .select(F.col("tconst").alias("parent_id"))
    .filter(F.col("parent_id").isNotNull())
    .distinct()
)

name_basics = (
    spark.table("imdb_dev.silver.slv_name_basics")
    .filter(F.col("_load_date") == load_date)
    .select(F.col("nconst").alias("parent_id"))
    .filter(F.col("parent_id").isNotNull())
    .distinct()
)

# Find distinct references that don't exist in the parent dataset
def find_orphans(child_df, parent_df, reference_column,
                 reference_type="single"):

    if reference_type == "array":
        references = (
            child_df
            .select(F.explode(F.col(reference_column)).alias("ref_id"))
        )
    else:
        references = child_df.select(
            F.col(reference_column).alias("ref_id")
        )

    references = (
        references
        .filter(F.col("ref_id").isNotNull())
        .distinct()
    )

    return references.join(
        parent_df,
        references.ref_id == parent_df.parent_id,
        "left_anti"
    ).count()


# Load child datasets
ratings = spark.table("imdb_dev.silver.slv_title_ratings").filter(
    F.col("_load_date") == load_date
)

crew = spark.table("imdb_dev.silver.slv_title_crew").filter(
    F.col("_load_date") == load_date
)

episode = spark.table("imdb_dev.silver.slv_title_episode").filter(
    F.col("_load_date") == load_date
)

principals = spark.table("imdb_dev.silver.slv_title_principals").filter(
    F.col("_load_date") == load_date
)

akas = spark.table("imdb_dev.silver.slv_title_akas").filter(
    F.col("_load_date") == load_date
)

names = spark.table("imdb_dev.silver.slv_name_basics").filter(
    F.col("_load_date") == load_date
)

# Execute referential integrity checks
checks = [
    ("ratings.tconst -> title.basics",
     ratings, title_basics, "tconst", "single"),

    ("crew.tconst -> title.basics",
     crew, title_basics, "tconst", "single"),

    ("episode.tconst -> title.basics",
     episode, title_basics, "tconst", "single"),

    ("episode.parentTconst -> title.basics",
     episode, title_basics, "parentTconst", "single"),

    ("principals.tconst -> title.basics",
     principals, title_basics, "tconst", "single"),

    ("principals.nconst -> name.basics",
     principals, name_basics, "nconst", "single"),

    ("akas.titleId -> title.basics",
     akas, title_basics, "titleId", "single"),

    ("crew.directors -> name.basics",
     crew, name_basics, "directors", "array"),

    ("crew.writers -> name.basics",
     crew, name_basics, "writers", "array"),

    ("names.knownForTitles -> title.basics",
     names, title_basics, "knownForTitles", "array")
]

results = []

for check_name, child, parent, column, ref_type in checks:

    orphan_count = find_orphans(
        child,
        parent,
        column,
        ref_type
    )

    results.append((check_name, orphan_count))

referential_integrity_df = spark.createDataFrame(
    results,
    ["referential_check", "orphan_reference_count"]
)

referential_integrity_df = (
    referential_integrity_df
    .withColumn(
        "status",
        F.when(
            F.col("orphan_reference_count") == 0,
            "PASSED"
        ).otherwise("REVIEW")
    )
)

display(referential_integrity_df)


# COMMAND ----------


from pyspark.sql import functions as F

# Parent IDs from Bronze
title_ids_bronze = (
    spark.table("imdb_dev.bronze.brz_title_basics")
    .filter(F.col("_load_date") == load_date)
    .select(F.col("tconst").alias("parent_id"))
    .filter(F.col("parent_id").isNotNull())
    .distinct()
)

name_ids_bronze = (
    spark.table("imdb_dev.bronze.brz_name_basics")
    .filter(F.col("_load_date") == load_date)
    .select(F.col("nconst").alias("parent_id"))
    .filter(F.col("parent_id").isNotNull())
    .distinct()
)

# Parent IDs from Silver
title_ids_silver = (
    spark.table("imdb_dev.silver.slv_title_basics")
    .filter(F.col("_load_date") == load_date)
    .select(F.col("tconst").alias("parent_id"))
    .filter(F.col("parent_id").isNotNull())
    .distinct()
)

name_ids_silver = (
    spark.table("imdb_dev.silver.slv_name_basics")
    .filter(F.col("_load_date") == load_date)
    .select(F.col("nconst").alias("parent_id"))
    .filter(F.col("parent_id").isNotNull())
    .distinct()
)


def classify_orphans(
    child_df,
    column_name,
    parent_bronze,
    parent_silver,
    reference_type="single"
):

    if reference_type == "array":
        references = child_df.select(
            F.explode(F.col(column_name)).alias("ref_id")
        )
    else:
        references = child_df.select(
            F.col(column_name).alias("ref_id")
        )

    references = (
        references
        .filter(F.col("ref_id").isNotNull())
        .distinct()
    )

    # References not found in Silver
    missing_from_silver = references.join(
        parent_silver,
        references.ref_id == parent_silver.parent_id,
        "left_anti"
    )

    # Of those, references not found even in Bronze
    missing_from_bronze = missing_from_silver.join(
        parent_bronze,
        missing_from_silver.ref_id == parent_bronze.parent_id,
        "left_anti"
    )

    bronze_only = (
        missing_from_silver
        .join(
            missing_from_bronze,
            on="ref_id",
            how="left_anti"
        )
    )

    return (
        bronze_only.count(),
        missing_from_bronze.count()
    )


# Child datasets
ratings = spark.table(
    "imdb_dev.silver.slv_title_ratings"
).filter(F.col("_load_date") == load_date)

crew = spark.table(
    "imdb_dev.silver.slv_title_crew"
).filter(F.col("_load_date") == load_date)

episode = spark.table(
    "imdb_dev.silver.slv_title_episode"
).filter(F.col("_load_date") == load_date)

principals = spark.table(
    "imdb_dev.silver.slv_title_principals"
).filter(F.col("_load_date") == load_date)

akas = spark.table(
    "imdb_dev.silver.slv_title_akas"
).filter(F.col("_load_date") == load_date)

names = spark.table(
    "imdb_dev.silver.slv_name_basics"
).filter(F.col("_load_date") == load_date)


checks = [
    ("ratings.tconst -> title.basics",
     ratings, "tconst", title_ids_bronze, title_ids_silver, "single"),

    ("crew.tconst -> title.basics",
     crew, "tconst", title_ids_bronze, title_ids_silver, "single"),

    ("episode.tconst -> title.basics",
     episode, "tconst", title_ids_bronze, title_ids_silver, "single"),

    ("episode.parentTconst -> title.basics",
     episode, "parentTconst", title_ids_bronze, title_ids_silver, "single"),

    ("principals.tconst -> title.basics",
     principals, "tconst", title_ids_bronze, title_ids_silver, "single"),

    ("principals.nconst -> name.basics",
     principals, "nconst", name_ids_bronze, name_ids_silver, "single"),

    ("akas.titleId -> title.basics",
     akas, "titleId", title_ids_bronze, title_ids_silver, "single"),

    ("crew.directors -> name.basics",
     crew, "directors", name_ids_bronze, name_ids_silver, "array"),

    ("crew.writers -> name.basics",
     crew, "writers", name_ids_bronze, name_ids_silver, "array"),

    ("names.knownForTitles -> title.basics",
     names, "knownForTitles", title_ids_bronze, title_ids_silver, "array")
]

results = []

for check_name, child, column, parent_bronze, parent_silver, ref_type in checks:

    bronze_only, missing_both = classify_orphans(
        child,
        column,
        parent_bronze,
        parent_silver,
        ref_type
    )

    results.append((
        check_name,
        bronze_only,
        missing_both
    ))

classification_df = spark.createDataFrame(
    results,
    [
        "referential_check",
        "present_in_bronze_quarantined_from_silver",
        "missing_even_from_bronze"
    ]
)

display(classification_df)


# COMMAND ----------

# MAGIC %md
# MAGIC Check Silver quarantine reasons

# COMMAND ----------

from pyspark.sql import functions as F

for table in [
    "imdb_dev.quarantine.qtn_title_basics",
    "imdb_dev.quarantine.qtn_name_basics"
]:
    print(f"\nQuarantine analysis: {table}")

    display(
        spark.table(table)
        .filter(F.col("_load_date") == load_date)
        .groupBy("_quarantine_reason")
        .count()
        .orderBy(F.desc("count"))
    )

# COMMAND ----------

principals = (
    spark.table("imdb_dev.silver.slv_title_principals")
    .filter(F.col("_load_date") == load_date)
)

bronze_names = (
    spark.table("imdb_dev.bronze.brz_name_basics")
    .filter(F.col("_load_date") == load_date)
    .select(F.col("nconst").alias("parent_id"))
    .distinct()
)

missing_person_ids = (
    principals
    .select(F.col("nconst").alias("ref_id"))
    .distinct()
    .join(
        bronze_names,
        F.col("ref_id") == F.col("parent_id"),
        "left_anti"
    )
)

print("Missing person IDs:", missing_person_ids.count())

display(missing_person_ids.limit(30))

# COMMAND ----------

crew = (
    spark.table("imdb_dev.silver.slv_title_crew")
    .filter(F.col("_load_date") == load_date)
)

def missing_crew_people(column_name):
    references = (
        crew
        .select(F.explode(F.col(column_name)).alias("ref_id"))
        .distinct()
    )

    return references.join(
        bronze_names,
        references.ref_id == bronze_names.parent_id,
        "left_anti"
    )

print("Missing director IDs:")
display(missing_crew_people("directors").limit(30))

print("Missing writer IDs:")
display(missing_crew_people("writers").limit(30))