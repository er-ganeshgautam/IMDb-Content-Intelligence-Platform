from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ============================================================
# IMDb CONTENT INTELLIGENCE PLATFORM
# GOLD DATA MODEL
# ============================================================

SILVER = "imdb_dev.silver_lf"
GOLD = "imdb_dev.gold_lf"

# ------------------------------------------------------------
# COMMON HELPERS
# ------------------------------------------------------------

def read_silver(table_name):
    return spark.read.table(f"{SILVER}.{table_name}")


def source_date():
    return F.col("_load_date").cast("date")


def add_processed_at(df):
    return df.withColumn("gold_processed_at", F.current_timestamp())


def latest_by_key(df, key_column):
    window = (
        Window
        .partitionBy(key_column)
        .orderBy(F.col("source_load_date").desc_nulls_last())
    )

    return (
        df.withColumn("_row_num", F.row_number().over(window))
          .filter(F.col("_row_num") == 1)
          .drop("_row_num")
    )


# ============================================================
# 1. DIMENSIONS
# ============================================================

# ------------------------------------------------------------
# DIM_TITLE
# Grain: One row per IMDb title (tconst)
# Type: Slowly changing dimension Type 1
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.dim_title")
def dim_title():

    df = (
        read_silver("slv_title_basics")
        .select(
            "tconst",
            "title_type",
            "primary_title",
            "original_title",
            "is_adult",
            "start_year",
            "end_year",
            "runtime_minutes",
            source_date().alias("source_load_date")
        )
        .filter(F.col("tconst").isNotNull())
    )

    df = latest_by_key(df, "tconst")

    return add_processed_at(
        df.withColumn(
            "title_key",
            F.xxhash64(F.concat(F.lit("TITLE:"), F.col("tconst")))
        ).select(
            "title_key",
            "tconst",
            "title_type",
            "primary_title",
            "original_title",
            "is_adult",
            "start_year",
            "end_year",
            "runtime_minutes",
            "source_load_date"
        )
    )


# ------------------------------------------------------------
# DIM_NAME
# Grain: One row per IMDb person (nconst)
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.dim_name")
def dim_name():

    df = (
        read_silver("slv_name_basics")
        .select(
            "nconst",
            "primary_name",
            "birth_year",
            "death_year",
            "primary_profession",
            source_date().alias("source_load_date")
        )
        .filter(F.col("nconst").isNotNull())
    )

    df = latest_by_key(df, "nconst")

    return add_processed_at(
        df.withColumn(
            "name_key",
            F.xxhash64(F.concat(F.lit("NAME:"), F.col("nconst")))
        ).select(
            "name_key",
            "nconst",
            "primary_name",
            "birth_year",
            "death_year",
            "primary_profession",
            "source_load_date"
        )
    )


# ------------------------------------------------------------
# DIM_GENRE
# Grain: One row per distinct genre
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.dim_genre")
def dim_genre():

    return add_processed_at(
        read_silver("slv_title_basics")
        .select(F.explode("genres").alias("genre_name"))
        .filter(
            F.col("genre_name").isNotNull()
            & (F.col("genre_name") != "")
        )
        .distinct()
        .withColumn(
            "genre_key",
            F.xxhash64(F.concat(F.lit("GENRE:"), F.col("genre_name")))
        )
        .select("genre_key", "genre_name")
    )


# ------------------------------------------------------------
# DIM_REGION
# Grain: One row per region code
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.dim_region")
def dim_region():

    return add_processed_at(
        read_silver("slv_title_akas")
        .select(F.col("region").alias("region_code"))
        .filter(
            F.col("region_code").isNotNull()
            & (F.col("region_code") != "")
        )
        .distinct()
        .withColumn(
            "region_key",
            F.xxhash64(F.concat(F.lit("REGION:"), F.col("region_code")))
        )
        .select("region_key", "region_code")
    )


# ------------------------------------------------------------
# DIM_LANGUAGE
# Grain: One row per language code
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.dim_language")
def dim_language():

    return add_processed_at(
        read_silver("slv_title_akas")
        .select(F.col("language").alias("language_code"))
        .filter(
            F.col("language_code").isNotNull()
            & (F.col("language_code") != "")
        )
        .distinct()
        .withColumn(
            "language_key",
            F.xxhash64(F.concat(F.lit("LANGUAGE:"), F.col("language_code")))
        )
        .select("language_key", "language_code")
    )


# ============================================================
# 2. CONTENT PERFORMANCE MART
# ============================================================

# ------------------------------------------------------------
# BRIDGE_TITLE_GENRES
# Grain: One title-genre association
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.bridge_title_genres")
def bridge_title_genres():

    titles = (
        read_silver("slv_title_basics")
        .select("tconst", F.explode("genres").alias("genre_name"))
        .filter(F.col("genre_name").isNotNull())
        .distinct()
    )

    dim_titles = spark.read.table(f"{GOLD}.dim_title").select(
        "tconst", "title_key"
    )

    dim_genres = spark.read.table(f"{GOLD}.dim_genre").select(
        "genre_name", "genre_key"
    )

    return add_processed_at(
        titles
        .join(dim_titles, "tconst", "inner")
        .join(dim_genres, "genre_name", "inner")
        .select("title_key", "genre_key")
        .distinct()
    )


# ------------------------------------------------------------
# FACT_TITLE_RATINGS
# Grain: One title per source snapshot date
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.fact_title_ratings")
def fact_title_ratings():

    ratings = (
        read_silver("slv_title_ratings")
        .select(
            "tconst",
            F.col("average_rating").cast("decimal(3,1)").alias("average_rating"),
            F.col("num_votes").cast("bigint").alias("num_votes"),
            source_date().alias("snapshot_date")
        )
        .filter(
            F.col("tconst").isNotNull()
            & F.col("snapshot_date").isNotNull()
        )
    )

    dim_titles = spark.read.table(f"{GOLD}.dim_title").select(
        "tconst", "title_key"
    )

    return add_processed_at(
        ratings
        .join(dim_titles, "tconst", "inner")
        .groupBy("title_key", "snapshot_date")
        .agg(
            F.max("average_rating").alias("average_rating"),
            F.max("num_votes").alias("num_votes")
        )
    )


# ------------------------------------------------------------
# TITLE PERFORMANCE VIEW
# One row per title using its latest rating snapshot
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.vw_title_performance")
def vw_title_performance():

    ratings = spark.read.table(f"{GOLD}.fact_title_ratings")

    window = (
        Window.partitionBy("title_key")
        .orderBy(F.col("snapshot_date").desc())
    )

    latest_ratings = (
        ratings
        .withColumn("_rn", F.row_number().over(window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
        .select(
            "title_key",
            "snapshot_date",
            "average_rating",
            "num_votes"
        )
    )

    titles = spark.read.table(f"{GOLD}.dim_title")

    return (
        titles
        .join(latest_ratings, "title_key", "left")
        .withColumn(
            "performance_category",
            F.when(
                (F.col("average_rating") >= 8.0)
                & (F.col("num_votes") >= 10000),
                "Highly Rated"
            )
            .when(
                (F.col("average_rating") >= 7.0)
                & (F.col("num_votes") >= 10000),
                "Well Rated"
            )
            .when(F.col("num_votes").isNull(), "Not Yet Rated")
            .otherwise("Other")
        )
    )


# ------------------------------------------------------------
# TOP RATED TITLES
# Consumers should apply ORDER BY when querying this view.
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.vw_top_rated_titles")
def vw_top_rated_titles():

    return (
        spark.read.table(f"{GOLD}.vw_title_performance")
        .filter(
            (F.col("num_votes") >= 10000)
            & (F.col("average_rating") >= 7.0)
        )
        .select(
            "tconst",
            "primary_title",
            "title_type",
            "start_year",
            "runtime_minutes",
            "snapshot_date",
            "average_rating",
            "num_votes",
            "performance_category"
        )
    )


# ------------------------------------------------------------
# GENRE PERFORMANCE
# Grain: One genre per snapshot date
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.vw_genre_performance")
def vw_genre_performance():

    ratings = spark.read.table(f"{GOLD}.fact_title_ratings")
    bridge = spark.read.table(f"{GOLD}.bridge_title_genres")
    genres = spark.read.table(f"{GOLD}.dim_genre")

    data = (
        bridge
        .join(ratings, "title_key", "inner")
        .join(genres, "genre_key", "inner")
    )

    return (
        data
        .groupBy("genre_key", "genre_name", "snapshot_date")
        .agg(
            F.countDistinct("title_key").alias("rated_titles"),
            F.round(F.avg("average_rating"), 2).alias("average_rating"),
            F.sum("num_votes").alias("total_votes"),
            F.countDistinct(
                F.when(
                    (F.col("average_rating") >= 8.0)
                    & (F.col("num_votes") >= 10000),
                    F.col("title_key")
                )
            ).alias("highly_rated_titles")
        )
        .withColumn(
            "highly_rated_percentage",
            F.round(
                F.col("highly_rated_titles") * 100
                / F.when(F.col("rated_titles") == 0, None)
                     .otherwise(F.col("rated_titles")),
                2
            )
        )
    )


# ------------------------------------------------------------
# TITLE TYPE PERFORMANCE
# Grain: One title type per snapshot date
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.vw_title_type_performance")
def vw_title_type_performance():

    data = (
        spark.read.table(f"{GOLD}.vw_title_performance")
        .filter(F.col("snapshot_date").isNotNull())
    )

    return (
        data
        .groupBy("title_type", "snapshot_date")
        .agg(
            F.countDistinct("title_key").alias("rated_titles"),
            F.round(F.avg("average_rating"), 2).alias("average_rating"),
            F.sum("num_votes").alias("total_votes"),
            F.countDistinct(
                F.when(
                    F.col("performance_category") == "Highly Rated",
                    F.col("title_key")
                )
            ).alias("highly_rated_titles")
        )
    )


# ============================================================
# 3. CATALOG & LOCALIZATION MART
# ============================================================

# ------------------------------------------------------------
# BRIDGE_TITLE_AKAS
# Grain: One alternative title record per title and ordering
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.bridge_title_akas")
def bridge_title_akas():

    akas = (
        read_silver("slv_title_akas")
        .select(
            "tconst",
            "ordering",
            "title",
            "region",
            "language",
            "types",
            "attributes",
            "is_original_title",
            source_date().alias("source_load_date")
        )
        .filter(F.col("tconst").isNotNull())
    )

    titles = spark.read.table(f"{GOLD}.dim_title").select(
        "tconst", "title_key"
    )

    regions = spark.read.table(f"{GOLD}.dim_region")
    languages = spark.read.table(f"{GOLD}.dim_language")

    return add_processed_at(
        akas
        .join(titles, "tconst", "inner")
        .join(
            regions,
            akas["region"] == regions["region_code"],
            "left"
        )
        .join(
            languages,
            akas["language"] == languages["language_code"],
            "left"
        )
        .select(
            "title_key",
            akas["ordering"],
            akas["title"],
            regions["region_key"],
            languages["language_key"],
            akas["types"],
            akas["attributes"],
            akas["is_original_title"],
            akas["source_load_date"]
        )
    )


# ------------------------------------------------------------
# FACT_EPISODE
# Grain: One row per episode
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.fact_episode")
def fact_episode():

    episodes = (
        read_silver("slv_title_episode")
        .select(
            "tconst",
            "parent_tconst",
            "season_number",
            "episode_number",
            source_date().alias("source_load_date")
        )
        .filter(F.col("tconst").isNotNull())
    )

    titles = spark.read.table(f"{GOLD}.dim_title")

    episode_titles = titles.select(
        F.col("tconst").alias("episode_tconst"),
        F.col("title_key").alias("episode_title_key")
    )

    parent_titles = titles.select(
        F.col("tconst").alias("parent_tconst"),
        F.col("title_key").alias("parent_title_key")
    )

    return add_processed_at(
        episodes
        .join(
            episode_titles,
            episodes["tconst"] == episode_titles["episode_tconst"],
            "inner"
        )
        .join(parent_titles, "parent_tconst", "left")
        .select(
            "episode_title_key",
            "parent_title_key",
            "season_number",
            "episode_number",
            "source_load_date"
        )
    )


# ------------------------------------------------------------
# CATALOG OVERVIEW
# Grain: One row per title
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.vw_catalog_overview")
def vw_catalog_overview():

    titles = spark.read.table(f"{GOLD}.dim_title")

    aka_metrics = (
        spark.read.table(f"{GOLD}.bridge_title_akas")
        .groupBy("title_key")
        .agg(
            F.count("*").alias("alternative_title_count"),
            F.countDistinct("region_key").alias("region_count"),
            F.countDistinct("language_key").alias("language_count")
        )
    )

    episode_metrics = (
        spark.read.table(f"{GOLD}.fact_episode")
        .filter(F.col("parent_title_key").isNotNull())
        .groupBy("parent_title_key")
        .agg(F.countDistinct("episode_title_key").alias("episode_count"))
        .withColumnRenamed("parent_title_key", "title_key")
    )

    return (
        titles
        .join(aka_metrics, "title_key", "left")
        .join(episode_metrics, "title_key", "left")
        .fillna({
            "alternative_title_count": 0,
            "region_count": 0,
            "language_count": 0,
            "episode_count": 0
        })
    )


# ------------------------------------------------------------
# LOCALIZATION COVERAGE
# Grain: One region-language combination
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.vw_localization_coverage")
def vw_localization_coverage():

    akas = spark.read.table(f"{GOLD}.bridge_title_akas")

    regions = spark.read.table(f"{GOLD}.dim_region").select(
        "region_key", "region_code"
    )

    languages = spark.read.table(f"{GOLD}.dim_language").select(
        "language_key", "language_code"
    )

    data = (
        akas
        .join(regions, "region_key", "left")
        .join(languages, "language_key", "left")
        .withColumn(
            "region_code",
            F.coalesce(F.col("region_code"), F.lit("UNKNOWN"))
        )
        .withColumn(
            "language_code",
            F.coalesce(F.col("language_code"), F.lit("UNKNOWN"))
        )
    )

    return (
        data
        .groupBy("region_code", "language_code")
        .agg(
            F.count("*").alias("alternative_title_records"),
            F.countDistinct("title_key").alias("distinct_titles"),
            F.sum(
                F.when(F.col("is_original_title") == True, 1).otherwise(0)
            ).alias("original_title_records")
        )
    )


# ============================================================
# 4. TALENT & COLLABORATION MART
# ============================================================

# ------------------------------------------------------------
# FACT_TITLE_CREDITS
# Grain: One title-person principal credit ordering
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.fact_title_credits")
def fact_title_credits():

    credits = (
        read_silver("slv_title_principals")
        .select(
            "tconst",
            "ordering",
            "nconst",
            "category",
            "job",
            "characters",
            source_date().alias("source_load_date")
        )
        .filter(
            F.col("tconst").isNotNull()
            & F.col("nconst").isNotNull()
        )
    )

    titles = spark.read.table(f"{GOLD}.dim_title").select(
        "tconst", "title_key"
    )

    names = spark.read.table(f"{GOLD}.dim_name").select(
        "nconst", "name_key"
    )

    return add_processed_at(
        credits
        .join(titles, "tconst", "inner")
        .join(names, "nconst", "inner")
        .select(
            "title_key",
            "name_key",
            "ordering",
            "category",
            "job",
            "characters",
            "source_load_date"
        )
    )


# ------------------------------------------------------------
# BRIDGE_TITLE_CREW
# Grain: One title-person-role association
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.bridge_title_crew")
def bridge_title_crew():

    crew = read_silver("slv_title_crew")

    directors = (
        crew
        .select(
            "tconst",
            F.explode("directors").alias("nconst")
        )
        .withColumn("crew_role", F.lit("DIRECTOR"))
    )

    writers = (
        crew
        .select(
            "tconst",
            F.explode("writers").alias("nconst")
        )
        .withColumn("crew_role", F.lit("WRITER"))
    )

    associations = (
        directors
        .unionByName(writers)
        .filter(
            F.col("tconst").isNotNull()
            & F.col("nconst").isNotNull()
        )
        .distinct()
    )

    titles = spark.read.table(f"{GOLD}.dim_title").select(
        "tconst", "title_key"
    )

    names = spark.read.table(f"{GOLD}.dim_name").select(
        "nconst", "name_key"
    )

    return add_processed_at(
        associations
        .join(titles, "tconst", "inner")
        .join(names, "nconst", "inner")
        .select("title_key", "name_key", "crew_role")
        .distinct()
    )


# ------------------------------------------------------------
# TALENT INSIGHTS
# Grain: One row per person
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.vw_talent_insights")
def vw_talent_insights():

    names = spark.read.table(f"{GOLD}.dim_name")

    credits = spark.read.table(f"{GOLD}.fact_title_credits")

    crew = spark.read.table(f"{GOLD}.bridge_title_crew")

    ratings = spark.read.table(f"{GOLD}.fact_title_ratings")

    rating_window = (
        Window.partitionBy("title_key")
        .orderBy(F.col("snapshot_date").desc())
    )

    latest_ratings = (
        ratings
        .withColumn("_rn", F.row_number().over(rating_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    principal_metrics = (
        credits
        .groupBy("name_key")
        .agg(
            F.count("*").alias("total_principal_credits"),
            F.countDistinct("title_key").alias("principal_titles"),
            F.countDistinct("category").alias("distinct_credit_categories")
        )
    )

    crew_metrics = (
        crew
        .groupBy("name_key")
        .agg(
            F.countDistinct(
                F.when(F.col("crew_role") == "DIRECTOR", F.col("title_key"))
            ).alias("directed_titles"),
            F.countDistinct(
                F.when(F.col("crew_role") == "WRITER", F.col("title_key"))
            ).alias("written_titles")
        )
    )

    person_title_associations = (
        credits.select("name_key", "title_key")
        .unionByName(crew.select("name_key", "title_key"))
        .distinct()
    )

    rating_metrics = (
        person_title_associations
        .join(latest_ratings, "title_key", "inner")
        .groupBy("name_key")
        .agg(
            F.countDistinct("title_key").alias("rated_associated_titles"),
            F.round(
                F.avg("average_rating"), 2
            ).alias("avg_associated_title_rating")
        )
    )

    association_metrics = (
        person_title_associations
        .groupBy("name_key")
        .agg(
            F.countDistinct("title_key").alias(
                "total_role_title_associations"
            )
        )
    )

    return (
        names
        .join(principal_metrics, "name_key", "left")
        .join(crew_metrics, "name_key", "left")
        .join(association_metrics, "name_key", "left")
        .join(rating_metrics, "name_key", "left")
        .fillna({
            "total_principal_credits": 0,
            "principal_titles": 0,
            "distinct_credit_categories": 0,
            "directed_titles": 0,
            "written_titles": 0,
            "total_role_title_associations": 0,
            "rated_associated_titles": 0
        })
        .select(
            "name_key",
            "nconst",
            "primary_name",
            "birth_year",
            "death_year",
            "primary_profession",
            "total_principal_credits",
            "principal_titles",
            "distinct_credit_categories",
            "directed_titles",
            "written_titles",
            "total_role_title_associations",
            "rated_associated_titles",
            "avg_associated_title_rating"
        )
    )


# ============================================================
# 5. APPLICATION-FACING VIEWS
# ============================================================

# ------------------------------------------------------------
# TITLE INTELLIGENCE
# Grain: One row per title
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.vw_title_intelligence")
def vw_title_intelligence():

    performance = spark.read.table(f"{GOLD}.vw_title_performance")

    catalog = spark.read.table(f"{GOLD}.vw_catalog_overview").select(
        "title_key",
        "alternative_title_count",
        "region_count",
        "language_count",
        "episode_count"
    )

    credits = (
        spark.read.table(f"{GOLD}.fact_title_credits")
        .groupBy("title_key")
        .agg(F.count("*").alias("principal_credit_count"))
    )

    crew = (
        spark.read.table(f"{GOLD}.bridge_title_crew")
        .groupBy("title_key")
        .agg(
            F.countDistinct(
                F.when(F.col("crew_role") == "DIRECTOR", F.col("name_key"))
            ).alias("director_count"),
            F.countDistinct(
                F.when(F.col("crew_role") == "WRITER", F.col("name_key"))
            ).alias("writer_count")
        )
    )

    return (
        performance
        .join(catalog, "title_key", "left")
        .join(credits, "title_key", "left")
        .join(crew, "title_key", "left")
        .select(
            "tconst",
            "primary_title",
            "title_type",
            "start_year",
            "runtime_minutes",
            "snapshot_date",
            "average_rating",
            "num_votes",
            "performance_category",
            "alternative_title_count",
            "region_count",
            "language_count",
            "episode_count",
            "principal_credit_count",
            "director_count",
            "writer_count"
        )
    )


# ------------------------------------------------------------
# PLATFORM OVERVIEW
# Grain: One row for application homepage KPIs
# ------------------------------------------------------------

@dp.materialized_view(name=f"{GOLD}.vw_platform_overview")
def vw_platform_overview():

    titles = spark.read.table(f"{GOLD}.dim_title")
    people = spark.read.table(f"{GOLD}.dim_name")
    performance = spark.read.table(f"{GOLD}.vw_title_performance")
    catalog = spark.read.table(f"{GOLD}.bridge_title_akas")
    episodes = spark.read.table(f"{GOLD}.fact_episode")
    regions = spark.read.table(f"{GOLD}.dim_region")
    languages = spark.read.table(f"{GOLD}.dim_language")

    title_metrics = titles.agg(
        F.countDistinct("title_key").alias("total_titles"),
        F.countDistinct("title_type").alias("title_types")
    )

    people_metrics = people.agg(
        F.countDistinct("name_key").alias("total_people")
    )

    rating_metrics = performance.agg(
        F.countDistinct(
            F.when(F.col("num_votes").isNotNull(), F.col("title_key"))
        ).alias("rated_titles"),
        F.round(F.avg("average_rating"), 2).alias("overall_average_rating"),
        F.sum("num_votes").alias("total_votes"),
        F.countDistinct(
            F.when(
                F.col("performance_category") == "Highly Rated",
                F.col("title_key")
            )
        ).alias("highly_rated_titles")
    )

    catalog_metrics = catalog.agg(
        F.count("*").alias("alternative_title_records")
    )

    episode_metrics = episodes.agg(
        F.countDistinct("episode_title_key").alias("total_episodes")
    )

    region_metrics = regions.agg(
        F.countDistinct("region_key").alias("regions_covered")
    )

    language_metrics = languages.agg(
        F.countDistinct("language_key").alias("languages_covered")
    )

    return (
        title_metrics
        .crossJoin(people_metrics)
        .crossJoin(rating_metrics)
        .crossJoin(catalog_metrics)
        .crossJoin(episode_metrics)
        .crossJoin(region_metrics)
        .crossJoin(language_metrics)
    )
