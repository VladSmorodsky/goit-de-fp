import os
from pathlib import Path

import pyspark.sql.functions as F
from pyspark.sql import SparkSession

PROJECT_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = Path(os.getenv("DATA_DIR", PROJECT_DIR / "data"))
SILVER_DIR = DATA_DIR / "silver"
GOLD_DIR = DATA_DIR / "gold"


if __name__ == "__main__":
    spark = SparkSession.builder.appName("SilverToGold").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    bio_df = (
        spark.read.parquet(str(SILVER_DIR / "athlete_bio"))
        .filter(
            F.col("height").isNotNull() & ~F.isnan("height")
            & F.col("weight").isNotNull() & ~F.isnan("weight")
        )
        .select("athlete_id", "sex", "country_noc", "height", "weight")
    )

    events_df = (
        spark.read.parquet(str(SILVER_DIR / "athlete_event_results"))
        .drop("country_noc")
        .withColumn("medal", F.coalesce(F.col("medal"), F.lit("No medal")))
    )

    avg_stats_df = (
        events_df
        .join(bio_df, on="athlete_id", how="inner")
        .groupBy("sport", "medal", "sex", "country_noc")
        .agg(
            F.avg("weight").alias("avg_weight"),
            F.avg("height").alias("avg_height"),
        )
        .withColumn("timestamp", F.current_timestamp())
    )

    gold_path = GOLD_DIR / "avg_stats"
    avg_stats_df.write.mode("overwrite").parquet(str(gold_path))

    result_df = spark.read.parquet(str(gold_path))
    print(f"Table 'avg_stats': {result_df.count()} rows saved to {gold_path}")
    result_df.show()

    spark.stop()
