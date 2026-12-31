
from pyspark import pipelines as dp
from pyspark.sql.functions import col, current_timestamp


# Unity Catalog Volume landing zone
BASE_PATH = "/Volumes/imdb_dev/landing/raw_files"

# Source datasets and their landing folders
DATASETS = {
    "brz_name_basics": "name_basics",
    "brz_title_ratings": "title_ratings",
}


def load_imdb_dataset(table_name, folder_name):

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
        .load(source_path)
        .withColumn("_source_file", col("_metadata.file_path"))
        .withColumn("_ingested_at", current_timestamp())
    )


@dp.table(
    name="brz_name_basics",
    comment="Raw IMDb name basics data ingested incrementally using Auto Loader."
)
def brz_name_basics():
    return load_imdb_dataset("brz_name_basics", "name_basics")


@dp.table(
    name="brz_title_ratings",
    comment="Raw IMDb title ratings data ingested incrementally using Auto Loader."
)
def brz_title_ratings():
    return load_imdb_dataset("brz_title_ratings", "title_ratings")
