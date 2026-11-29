import pyspark.sql.functions as F
from pyspark.sql import SparkSession

from configs import (
    EVENT_RESULTS_TABLE,
    EVENT_RESULTS_TOPIC,
    KAFKA_PACKAGE,
    MYSQL_CONNECTOR_JAR,
    jdbc_options,
    spark_kafka_options,
)

if __name__ == "__main__":
    spark = (
        SparkSession.builder
        .appName("EventResultsToKafka")
        .config("spark.jars", str(MYSQL_CONNECTOR_JAR))
        .config("spark.jars.packages", KAFKA_PACKAGE)
        .getOrCreate()
    )

    results_df = (
        spark.read.format("jdbc")
        .options(**jdbc_options, dbtable=EVENT_RESULTS_TABLE)
        .load()
    )

    (
        results_df
        .select(
            F.col("athlete_id").cast("string").alias("key"),
            F.to_json(F.struct("*")).alias("value"),
        )
        .write.format("kafka")
        .options(**spark_kafka_options)
        .option("topic", EVENT_RESULTS_TOPIC)
        .save()
    )

    print(f"Table '{EVENT_RESULTS_TABLE}' written to topic '{EVENT_RESULTS_TOPIC}'")
    spark.stop()
