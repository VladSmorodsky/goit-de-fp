import os
from pathlib import Path

import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import StringType

PROJECT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.getenv("DATA_DIR", PROJECT_DIR / "data"))
BRONZE_DIR = DATA_DIR / "bronze"
SILVER_DIR = DATA_DIR / "silver"

TABLES = ("athlete_bio", "athlete_event_results")
NUMERIC_COLUMNS = ("height", "weight")
RANGE_PATTERN = r"^(\d+(?:\.\d+)?)-(\d+(?:\.\d+)?)$"


def clean_text(column):
    return F.regexp_replace(column, r"""[^a-zA-Z0-9,."']""", "")


def to_number(column):
    value = F.regexp_replace(column, r"[\s ]", "")
    low = F.regexp_extract(value, RANGE_PATTERN, 1).try_cast("double")
    high = F.regexp_extract(value, RANGE_PATTERN, 2).try_cast("double")
    return F.when(value.rlike(RANGE_PATTERN), (low + high) / 2).otherwise(value.try_cast("double"))


def prepare_column(field):
    column = F.col(field.name)
    if field.name in NUMERIC_COLUMNS:
        return to_number(column).alias(field.name)
    if isinstance(field.dataType, StringType):
        return clean_text(column).alias(field.name)
    return column


if __name__ == "__main__":
    spark = SparkSession.builder.appName("BronzeToSilver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    for table in TABLES:
        df = spark.read.parquet(str(BRONZE_DIR / table))

        df = df.select([prepare_column(field) for field in df.schema.fields])

        df = df.dropDuplicates()

        silver_path = SILVER_DIR / table
        df.write.mode("overwrite").parquet(str(silver_path))
        print(f"Table '{table}': {df.count()} rows saved to {silver_path}")
        df.show()

    spark.stop()
