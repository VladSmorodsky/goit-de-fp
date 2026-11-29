from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import IntegerType, LongType, StringType, StructField, StructType

from configs import (
    ATHLETE_BIO_TABLE,
    CHECKPOINT_DIR,
    ENRICHED_AGG_TABLE,
    ENRICHED_AGG_TOPIC,
    EVENT_RESULTS_TOPIC,
    KAFKA_PACKAGE,
    MYSQL_CONNECTOR_JAR,
    jdbc_options,
    output_jdbc_options,
    spark_kafka_options,
)

spark = (
    SparkSession.builder
    .config("spark.jars", str(MYSQL_CONNECTOR_JAR))
    .config("spark.jars.packages", KAFKA_PACKAGE)
    .appName("OlimpicApp")
    .getOrCreate()
)

# 1. Get athlete's bio
bio_df = (
    spark.read.format("jdbc")
    .options(**jdbc_options, dbtable=ATHLETE_BIO_TABLE)
    .load()
)

# 2. Filter data
bio_df = (
    bio_df
    .withColumn("height", F.col("height").try_cast("double"))
    .withColumn("weight", F.col("weight").try_cast("double"))
    .filter(
        F.col("height").isNotNull() & ~F.isnan("height")
        & F.col("weight").isNotNull() & ~F.isnan("weight")
    )
)
bio_df.show()

# 3. Read event results from Kafka
event_results_schema = StructType([
    StructField("edition", StringType()),
    StructField("edition_id", IntegerType()),
    StructField("country_noc", StringType()),
    StructField("sport", StringType()),
    StructField("event", StringType()),
    StructField("result_id", LongType()),
    StructField("athlete", StringType()),
    StructField("athlete_id", IntegerType()),
    StructField("pos", StringType()),
    StructField("medal", StringType()),
    StructField("isTeamSport", StringType()),
])

events_df = (
    spark.readStream.format("kafka")
    .options(**spark_kafka_options)
    .option("subscribe", EVENT_RESULTS_TOPIC)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", 50000)
    .load()
    # value в Kafka — байти: bytes -> string -> struct -> окремі колонки
    .select(F.from_json(F.col("value").cast("string"), event_results_schema).alias("data"))
    .select("data.*")
)

# 4. Join event results (stream) with athlete's bio (static) by athlete_id

bio_for_join = (
    bio_df
    .select("athlete_id", "sex", "country_noc", "height", "weight")
    .cache()
)

joined_df = (
    events_df
    .drop("country_noc")
    .join(F.broadcast(bio_for_join), on="athlete_id", how="inner")
    .withColumn(
        "medal",
        F.when(F.col("medal").isNull() | (F.col("medal") == "nan"), "No medal")
        .otherwise(F.col("medal")),
    )
)

# 5. Average height and weight per sport, medal, sex and country
agg_df = (
    joined_df
    .groupBy("sport", "medal", "sex", "country_noc")
    .agg(
        F.avg("height").alias("avg_height"),
        F.avg("weight").alias("avg_weight"),
    )
    .withColumn("timestamp", F.current_timestamp())
)

# 6. Stream aggregates to the output Kafka topic and MySQL table


def write_batch(batch_df, batch_id):
    batch_df.persist()

    (
        batch_df
        .select(
            F.concat_ws("|", "sport", "medal", "sex",
                        "country_noc").alias("key"),
            F.to_json(F.struct("*")).alias("value"),
        )
        .write.format("kafka")
        .options(**spark_kafka_options)
        .option("topic", ENRICHED_AGG_TOPIC)
        .save()
    )

    (
        batch_df.write.format("jdbc")
        .options(**output_jdbc_options, dbtable=ENRICHED_AGG_TABLE)
        .mode("append")
        .save()
    )

    print(f"Batch {batch_id}: {batch_df.count()} rows written "
          f"to topic '{ENRICHED_AGG_TOPIC}' and table '{ENRICHED_AGG_TABLE}'")
    batch_df.unpersist()


query = (
    agg_df.writeStream
    .foreachBatch(write_batch)
    .outputMode("update")
    .option("checkpointLocation", str(CHECKPOINT_DIR / "athlete_enriched_agg"))
    .start()
)
query.awaitTermination()
