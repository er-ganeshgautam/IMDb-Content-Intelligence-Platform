
from pyspark import pipelines as dp
from pyspark.sql import functions as F


# ---------------------------------------------------------
# CONFIGURATION
# ---------------------------------------------------------

BRONZE = "imdb_dev.bronze_lf"
SILVER = "imdb_dev.silver_lf"
QUARANTINE = "imdb_dev.quarantine_lf"


# ---------------------------------------------------------
# COMMON FUNCTIONS
# ---------------------------------------------------------

def source(table_name):
    return spark.read.table(f"{BRONZE}.{table_name}")


def add_quarantine_reason(df, rules):
    conditions = [
        F.when(condition, F.lit(reason))
        for reason, condition in rules.items()
    ]

    return (
        df.withColumn(
            "_quarantine_reason",
            F.concat_ws(" | ", *conditions)
        )
        .withColumn("_silver_processed_at", F.current_timestamp())
    )


def valid_rows(df):
    return df.filter(F.col("_quarantine_reason") == "")


def invalid_rows(df):
    return df.filter(F.col("_quarantine_reason") != "")


def split_array(column_name):
    value = F.trim(F.col(column_name))

    return (
        F.when(
            value.isNull() | (value == r"\N") | (value == ""),
            F.lit(None).cast("array<string>")
        )
        .otherwise(F.split(value, ","))
    )


# ---------------------------------------------------------
# 1. TITLE BASICS
# ---------------------------------------------------------

def prepare_title_basics():
    df = (
        source("brz_title_basics")
        .withColumn("tconst", F.trim("tconst"))
        .withColumn("title_type", F.trim("titleType"))
        .withColumn("primary_title", F.trim("primaryTitle"))
        .withColumn("original_title", F.trim("originalTitle"))
        .withColumn(
            "is_adult",
            F.when(F.trim("isAdult") == "1", True)
             .when(F.trim("isAdult") == "0", False)
             .otherwise(None)
        )
        .withColumn(
            "start_year",
            F.expr("try_cast(`startYear` AS INT)")
        )
        .withColumn(
            "end_year",
            F.expr("try_cast(`endYear` AS INT)")
        )
        .withColumn(
            "runtime_minutes",
            F.expr("try_cast(`runtimeMinutes` AS INT)")
        )
        .withColumn("genres", split_array("genres"))
    )

    rules = {
        "MISSING_TCONST": F.col("tconst").isNull() | (F.col("tconst") == ""),
        "MISSING_TITLE_TYPE": F.col("title_type").isNull() | (F.col("title_type") == ""),
        "MISSING_PRIMARY_TITLE": F.col("primary_title").isNull() | (F.col("primary_title") == ""),
        "INVALID_IS_ADULT": (
                F.col("isAdult").isNull()
                | ~F.trim("isAdult").isin("0", "1")
            ),
        "INVALID_START_YEAR": (
            F.col("startYear").isNotNull()
            & (F.trim("startYear") != r"\N")
            & F.col("start_year").isNull()
        ),
        "INVALID_END_YEAR": (
            F.col("endYear").isNotNull()
            & (F.trim("endYear") != r"\N")
            & F.col("end_year").isNull()
        ),
        "INVALID_RUNTIME": (
            F.col("runtimeMinutes").isNotNull()
            & (F.trim("runtimeMinutes") != r"\N")
            & (
                F.col("runtime_minutes").isNull()
                | (F.col("runtime_minutes") < 0)
            )
        )
    }

    return add_quarantine_reason(df, rules)


@dp.materialized_view(
    name=f"{SILVER}.slv_title_basics",
    comment="Validated and typed IMDb title attributes."
)
@dp.expect_or_fail("required_title_identifier", "tconst IS NOT NULL AND tconst != ''")
@dp.expect_or_fail("valid_adult_flag", "is_adult IS NOT NULL")
def slv_title_basics():
    return valid_rows(prepare_title_basics())


@dp.materialized_view(
    name=f"{QUARANTINE}.qtn_title_basics",
    comment="Invalid IMDb title basics records with rejection reasons."
)
def qtn_title_basics():
    return invalid_rows(prepare_title_basics())


# ---------------------------------------------------------
# 2. TITLE RATINGS
# ---------------------------------------------------------

def prepare_title_ratings():
    df = (
        source("brz_title_ratings")
        .withColumn("tconst", F.trim("tconst"))
        .withColumn(
            "average_rating",
            F.expr("try_cast(`averageRating` AS DECIMAL(3,1))")
        )
        .withColumn(
            "num_votes",
            F.expr("try_cast(`numVotes` AS BIGINT)")
        )
    )

    rules = {
        "MISSING_TCONST": F.col("tconst").isNull() | (F.col("tconst") == ""),
        "INVALID_AVERAGE_RATING": (
            F.col("average_rating").isNull()
            | (F.col("average_rating") < 0)
            | (F.col("average_rating") > 10)
        ),
        "INVALID_NUM_VOTES": (
            F.col("num_votes").isNull()
            | (F.col("num_votes") < 0)
        )
    }

    return add_quarantine_reason(df, rules)


@dp.materialized_view(
    name=f"{SILVER}.slv_title_ratings",
    comment="Validated IMDb title ratings and vote counts."
)
@dp.expect_or_fail("valid_rating_range", "average_rating >= 0 AND average_rating <= 10")
@dp.expect_or_fail("non_negative_votes", "num_votes >= 0")
def slv_title_ratings():
    return valid_rows(prepare_title_ratings())


@dp.materialized_view(
    name=f"{QUARANTINE}.qtn_title_ratings",
    comment="Invalid IMDb ratings records."
)
def qtn_title_ratings():
    return invalid_rows(prepare_title_ratings())


# ---------------------------------------------------------
# 3. ALTERNATIVE TITLES
# ---------------------------------------------------------

def prepare_title_akas():
    df = (
        source("brz_title_akas")
        .withColumnRenamed("titleId", "tconst")
        .withColumn("tconst", F.trim("tconst"))
        .withColumn(
            "ordering",
            F.expr("try_cast(`ordering` AS INT)")
        )
        .withColumn("title", F.trim("title"))
        .withColumn("region", F.trim("region"))
        .withColumn("language", F.trim("language"))
        .withColumn("types", split_array("types"))
        .withColumn("attributes", split_array("attributes"))
        .withColumn(
            "is_original_title",
            F.when(F.trim("isOriginalTitle") == "1", True)
             .when(F.trim("isOriginalTitle") == "0", False)
             .otherwise(None)
        )
    )

    rules = {
        "MISSING_TCONST": F.col("tconst").isNull() | (F.col("tconst") == ""),
        "INVALID_ORDERING": F.col("ordering").isNull() | (F.col("ordering") <= 0),
        "MISSING_TITLE": F.col("title").isNull() | (F.col("title") == ""),
        "INVALID_ORIGINAL_TITLE_FLAG": F.col("is_original_title").isNull()
    }

    return add_quarantine_reason(df, rules)


@dp.materialized_view(
    name=f"{SILVER}.slv_title_akas",
    comment="Validated alternative title and localization records."
)
@dp.expect_or_fail("required_title_identifier", "tconst IS NOT NULL AND tconst != ''")
@dp.expect_or_fail("valid_akas_ordering", "ordering > 0")
def slv_title_akas():
    return valid_rows(prepare_title_akas())


@dp.materialized_view(
    name=f"{QUARANTINE}.qtn_title_akas",
    comment="Invalid alternative title records."
)
def qtn_title_akas():
    return invalid_rows(prepare_title_akas())


# ---------------------------------------------------------
# 4. TITLE CREW
# ---------------------------------------------------------

def prepare_title_crew():
    df = (
        source("brz_title_crew")
        .withColumn("tconst", F.trim("tconst"))
        .withColumn("directors", split_array("directors"))
        .withColumn("writers", split_array("writers"))
    )

    rules = {
        "MISSING_TCONST": F.col("tconst").isNull() | (F.col("tconst") == "")
    }

    return add_quarantine_reason(df, rules)


@dp.materialized_view(
    name=f"{SILVER}.slv_title_crew",
    comment="Validated IMDb title director and writer identifiers."
)
@dp.expect_or_fail("required_title_identifier", "tconst IS NOT NULL AND tconst != ''")
def slv_title_crew():
    return valid_rows(prepare_title_crew())


@dp.materialized_view(
    name=f"{QUARANTINE}.qtn_title_crew",
    comment="Invalid IMDb crew records."
)
def qtn_title_crew():
    return invalid_rows(prepare_title_crew())


# ---------------------------------------------------------
# 5. TITLE EPISODES
# ---------------------------------------------------------

def prepare_title_episode():
    df = (
        source("brz_title_episode")
        .withColumn("tconst", F.trim("tconst"))
        .withColumn("parent_tconst", F.trim("parentTconst"))
        .withColumn(
            "season_number",
            F.expr("try_cast(`seasonNumber` AS INT)")
        )
        .withColumn(
            "episode_number",
            F.expr("try_cast(`episodeNumber` AS INT)")
        )
    )

    rules = {
        "MISSING_EPISODE_ID": F.col("tconst").isNull() | (F.col("tconst") == ""),
        "MISSING_PARENT_ID": (
            F.col("parent_tconst").isNull()
            | (F.col("parent_tconst") == "")
            | (F.col("parent_tconst") == r"\N")
        ),
        "INVALID_SEASON_NUMBER": (
            F.col("seasonNumber").isNotNull()
            & (F.trim("seasonNumber") != r"\N")
            & (
                F.col("season_number").isNull()
                | (F.col("season_number") < 0)
            )
        ),
        "INVALID_EPISODE_NUMBER": (
            F.col("episodeNumber").isNotNull()
            & (F.trim("episodeNumber") != r"\N")
            & (
                F.col("episode_number").isNull()
                | (F.col("episode_number") < 0)
            )
        )
    }

    return add_quarantine_reason(df, rules)


@dp.materialized_view(
    name=f"{SILVER}.slv_title_episode",
    comment="Validated IMDb episode and parent-title relationships."
)
@dp.expect_or_fail("required_episode_identifier", "tconst IS NOT NULL AND tconst != ''")
@dp.expect_or_fail("required_parent_identifier", "parent_tconst IS NOT NULL")
def slv_title_episode():
    return valid_rows(prepare_title_episode())


@dp.materialized_view(
    name=f"{QUARANTINE}.qtn_title_episode",
    comment="Invalid IMDb episode records."
)
def qtn_title_episode():
    return invalid_rows(prepare_title_episode())


# ---------------------------------------------------------
# 6. TITLE PRINCIPALS
# ---------------------------------------------------------

def prepare_title_principals():
    df = (
        source("brz_title_principals")
        .withColumn("tconst", F.trim("tconst"))
        .withColumn(
            "ordering",
            F.expr("try_cast(`ordering` AS INT)")
        )
        .withColumn("nconst", F.trim("nconst"))
        .withColumn("category", F.trim("category"))
        .withColumn("job", F.trim("job"))
    )

    rules = {
        "MISSING_TCONST": F.col("tconst").isNull() | (F.col("tconst") == ""),
        "INVALID_ORDERING": F.col("ordering").isNull() | (F.col("ordering") <= 0),
        "MISSING_NCONST": F.col("nconst").isNull() | (F.col("nconst") == ""),
        "MISSING_CATEGORY": F.col("category").isNull() | (F.col("category") == "")
    }

    return add_quarantine_reason(df, rules)


@dp.materialized_view(
    name=f"{SILVER}.slv_title_principals",
    comment="Validated IMDb principal cast and crew credits."
)
@dp.expect_or_fail("required_title_identifier", "tconst IS NOT NULL AND tconst != ''")
@dp.expect_or_fail("required_person_identifier", "nconst IS NOT NULL AND nconst != ''")
def slv_title_principals():
    return valid_rows(prepare_title_principals())


@dp.materialized_view(
    name=f"{QUARANTINE}.qtn_title_principals",
    comment="Invalid IMDb principal credit records."
)
def qtn_title_principals():
    return invalid_rows(prepare_title_principals())


# ---------------------------------------------------------
# 7. NAME BASICS
# ---------------------------------------------------------

def prepare_name_basics():
    df = (
        source("brz_name_basics")
        .withColumn("nconst", F.trim("nconst"))
        .withColumn("primary_name", F.trim("primaryName"))
        .withColumn(
            "birth_year",
            F.expr("try_cast(`birthYear` AS INT)")
        )
        .withColumn(
            "death_year",
            F.expr("try_cast(`deathYear` AS INT)")
        )
        .withColumn("primary_profession", split_array("primaryProfession"))
        .withColumn("known_for_titles", split_array("knownForTitles"))
    )

    rules = {
        "MISSING_NCONST": F.col("nconst").isNull() | (F.col("nconst") == ""),
        "MISSING_PRIMARY_NAME": (
            F.col("primary_name").isNull()
            | (F.col("primary_name") == "")
        ),
        "INVALID_BIRTH_YEAR": (
            F.col("birthYear").isNotNull()
            & (F.trim("birthYear") != r"\N")
            & F.col("birth_year").isNull()
        ),
        "INVALID_DEATH_YEAR": (
            F.col("deathYear").isNotNull()
            & (F.trim("deathYear") != r"\N")
            & F.col("death_year").isNull()
        )
    }

    return add_quarantine_reason(df, rules)


@dp.materialized_view(
    name=f"{SILVER}.slv_name_basics",
    comment="Validated IMDb person attributes and professions."
)
@dp.expect_or_fail("required_person_identifier", "nconst IS NOT NULL AND nconst != ''")
@dp.expect_or_fail("required_person_name", "primary_name IS NOT NULL AND primary_name != ''")
def slv_name_basics():
    return valid_rows(prepare_name_basics())


@dp.materialized_view(
    name=f"{QUARANTINE}.qtn_name_basics",
    comment="Invalid IMDb name records."
)
def qtn_name_basics():
    return invalid_rows(prepare_name_basics())
