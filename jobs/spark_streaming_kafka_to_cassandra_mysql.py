from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col,
    from_json,
    to_timestamp,
    to_date,
    hour,
    count,
    countDistinct,
    sum as spark_sum,
    when,
    lit
)
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType
)

MYSQL_URL = "jdbc:mysql://dt-mysql:3306/etl_dw"
MYSQL_PROPERTIES = {
    "user": "root",
    "password": "root",
    "driver": "com.mysql.cj.jdbc.Driver"
}

KAFKA_BOOTSTRAP = "dt-kafka:29092"
TOPIC = "tracking_events"

schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("create_time", StringType(), True),
    StructField("bid", StringType(), True),
    StructField("bn", StringType(), True),
    StructField("campaign_id", StringType(), True),
    StructField("cd", StringType(), True),
    StructField("custom_track", StringType(), True),
    StructField("de", StringType(), True),
    StructField("dl", StringType(), True),
    StructField("dt", StringType(), True),
    StructField("ed", StringType(), True),
    StructField("ev", StringType(), True),
    StructField("group_id", StringType(), True),
    StructField("id", StringType(), True),
    StructField("job_id", StringType(), True),
    StructField("md", StringType(), True),
    StructField("publisher_id", StringType(), True),
    StructField("rl", StringType(), True),
    StructField("sr", StringType(), True),
    StructField("ts", StringType(), True),
    StructField("tz", StringType(), True),
    StructField("ua", StringType(), True),
    StructField("uid", StringType(), True),
    StructField("utm_campaign", StringType(), True),
    StructField("utm_content", StringType(), True),
    StructField("utm_medium", StringType(), True),
    StructField("utm_source", StringType(), True),
    StructField("utm_term", StringType(), True),
    StructField("v", StringType(), True),
    StructField("vp", StringType(), True),
])

def write_to_mysql(batch_df, batch_id):
    if batch_df.rdd.isEmpty():
        print(f"[BATCH {batch_id}] Empty batch")
        return

    print(f"[BATCH {batch_id}] Writing batch to MySQL")

    fact_df = (
        batch_df
        .filter(col("event_date").isNotNull())
        .filter(col("event_hour").isNotNull())
        .filter(col("custom_track").isNotNull())
        .groupBy("event_date", "event_hour", "custom_track")
        .agg(
            count("*").alias("total_events"),
            countDistinct("uid").alias("unique_users"),
            spark_sum("bid_double").alias("total_bid")
        )
    )

    fact_df.write.jdbc(
        url=MYSQL_URL,
        table="fact_events_hourly_final",
        mode="append",
        properties=MYSQL_PROPERTIES
    )

    campaign_df = (
        batch_df
        .filter(col("event_date").isNotNull())
        .filter(col("event_hour").isNotNull())
        .filter(col("campaign_id").isNotNull())
        .filter(col("custom_track").isNotNull())
        .groupBy("event_date", "event_hour", "campaign_id", "custom_track")
        .agg(
            count("*").alias("total_events"),
            countDistinct("uid").alias("unique_users"),
            spark_sum("bid_double").alias("total_bid")
        )
    )

    campaign_df.write.jdbc(
        url=MYSQL_URL,
        table="fact_campaign_hourly",
        mode="append",
        properties=MYSQL_PROPERTIES
    )

    print(f"[BATCH {batch_id}] MySQL write completed")

def main():
    spark = (
        SparkSession.builder
        .appName("DigitalTransformationTrackingStreaming")
        .config("spark.cassandra.connection.host", "dt-cassandra")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    raw_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed = (
        raw_stream
        .selectExpr("CAST(value AS STRING) AS json_value")
        .select(from_json(col("json_value"), schema).alias("data"))
        .select("data.*")
    )

    cleaned = (
        parsed
        .withColumn("bid_double", col("bid").cast(DoubleType()))
        .withColumn(
            "event_ts",
            when(col("ts").isNotNull(), to_timestamp(col("ts")))
            .otherwise(to_timestamp(col("create_time")))
        )
        .withColumn("event_date", to_date(col("event_ts")))
        .withColumn("event_hour", hour(col("event_ts")))
        .withColumn("device_type", col("dt"))
        .withColumn("raw_id", when(col("id").isNotNull(), col("id")).otherwise(col("event_id")))
    )

    raw_to_cassandra = (
        cleaned
        .select(
            col("raw_id").alias("id"),
            col("create_time"),
            col("custom_track"),
            col("job_id"),
            col("campaign_id"),
            col("group_id"),
            col("publisher_id"),
            col("bid_double").alias("bid"),
            col("event_ts").alias("ts"),
            col("uid"),
            col("device_type"),
            col("utm_source")
        )   
        .filter(col("id").isNotNull())
    )

    cassandra_query = (
        raw_to_cassandra.writeStream
        .format("org.apache.spark.sql.cassandra")
        .option("keyspace", "logs")
        .option("table", "tracking_raw_kafka")
        .option("checkpointLocation", "/opt/project/checkpoints/cassandra_raw")
        .outputMode("append")
        .start()
    )

    mysql_query = (
        cleaned.writeStream
        .foreachBatch(write_to_mysql)
        .option("checkpointLocation", "/opt/project/checkpoints/mysql_fact")
        .outputMode("append")
        .start()
    )

    print("[INFO] Spark streaming job started")
    spark.streams.awaitAnyTermination()

if __name__ == "__main__":
    main()