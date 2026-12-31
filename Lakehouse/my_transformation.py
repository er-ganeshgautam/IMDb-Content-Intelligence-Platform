

from pyspark import pipelines as dp
from pyspark.sql.functions import (
    col,
    current_timestamp,
    regexp_extract,
    to_date
)

BASE_PATH = "/Volumes/imdb_dev/landing/raw_files"


def load_imdb_dataset(folder_name):

    source_path = f"{BASE_PATH}/{folder_name}/"

    return (
        spark.readStream
        .format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("delimiter", "\t")
        .option("cloudFiles.inferColumnTypes", "false")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .option("rescuedDataColumn", "_rescued_data")
        .option("pathGlobFilter", "*.tsv")
        .load(source_path)
        .withColumn("_source_file", col("_metadata.file_path"))
        .withColumn(
            "_load_date",
            to_date(
                regexp_extract(
                    col("_metadata.file_path"),
                    r"load_date=(\d{4}-\d{2}-\d{2})",
                    1
                )
            )
        )
        .withColumn("_ingested_at", current_timestamp())
    )


@dp.table(
    name="brz_title_basics",
    comment="Raw IMDb title basics dataset."
)
def brz_title_basics():
    return load_imdb_dataset("title_basics")


@dp.table(
    name="brz_title_ratings",
    comment="Raw IMDb title ratings dataset."
)
def brz_title_ratings():
    return load_imdb_dataset("title_ratings")


@dp.table(
    name="brz_title_akas",
    comment="Raw IMDb alternative titles dataset."
)
def brz_title_akas():
    return load_imdb_dataset("title_akas")


@dp.table(
    name="brz_title_crew",
    comment="Raw IMDb title directors and writers dataset."
)
def brz_title_crew():
    return load_imdb_dataset("title_crew")


@dp.table(
    name="brz_title_episode",
    comment="Raw IMDb episode relationships dataset."
)
def brz_title_episode():
    return load_imdb_dataset("title_episode")


@dp.table(
    name="brz_title_principals",
    comment="Raw IMDb principal cast and crew dataset."
)
def brz_title_principals():
    return load_imdb_dataset("title_principals")


@dp.table(
    name="brz_name_basics",
    comment="Raw IMDb name basics dataset."
)
def brz_name_basics():
    return load_imdb_dataset("name_basics")
