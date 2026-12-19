"""
Spark Structured Streaming : topic Kafka `stations`
  -> taux de remplissage + statut (EMPTY / FULL / OK)
  -> MongoDB  (collection velib.network_state : état courant, 1 doc par station)
  -> HDFS     (archive Parquet de l'historique, partitionnée par date)

Lancement (depuis la racine du projet) :
  docker exec -it spark /opt/spark/bin/spark-submit \
    --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 \
    /opt/big-data/streaming/stream_fill_rate.py
"""
import os

from pyspark.sql import SparkSession, Window, functions as F
from pyspark.sql.types import (BooleanType, DoubleType, IntegerType, LongType,
                               StringType, StructField, StructType)

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "kafka:9092")
HDFS = os.getenv("HDFS_URL", "hdfs://namenode:9000")
MONGO = os.getenv("MONGO_URI", "mongodb://mongo:27017")

schema = StructType([
    StructField("station_id", StringType()),
    StructField("station_code", StringType()),
    StructField("name", StringType()),
    StructField("lat", DoubleType()),
    StructField("lon", DoubleType()),
    StructField("capacity", IntegerType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType()),
    StructField("mechanical", IntegerType()),
    StructField("ebike", IntegerType()),
    StructField("is_renting", IntegerType()),
    StructField("is_returning", IntegerType()),
    StructField("last_reported", LongType()),
    StructField("ingest_ts", StringType()),
])

spark = (SparkSession.builder.appName("velib-stream-fill-rate")
         .config("spark.sql.shuffle.partitions", "8")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", KAFKA)
       .option("subscribe", "stations")
       .option("startingOffsets", "earliest")
       .load())

df = (raw.select(F.from_json(F.col("value").cast("string"), schema).alias("d")).select("d.*")
      .withColumn("event_time", F.to_timestamp("ingest_ts"))
      .withColumn("fill_rate",
                  F.when(F.col("capacity") > 0,
                         F.col("num_bikes_available") / F.col("capacity")).otherwise(F.lit(None)))
      .withColumn("status",
                  F.when(F.col("num_bikes_available") == 0, "EMPTY")
                   .when(F.col("num_docks_available") == 0, "FULL")
                   .otherwise("OK"))
      .withColumn("date", F.to_date("event_time"))
      .withWatermark("event_time", "10 minutes"))


def write_batch(batch_df, batch_id):
    batch_df.persist()
    # 1) Archive HDFS (historique complet)
    (batch_df.write.mode("append").partitionBy("date")
     .parquet(f"{HDFS}/velib/stations_history"))
    # 2) MongoDB : état courant (dernier relevé de chaque station)
    latest = (batch_df.withColumn("rn", F.row_number().over(
        Window.partitionBy("station_id").orderBy(F.col("event_time").desc())))
        .filter("rn = 1").drop("rn"))
    (latest.write.format("mongodb").mode("append")
     .option("connection.uri", MONGO).option("database", "velib")
     .option("collection", "network_state")
     .option("operationType", "replace").option("idFieldList", "station_id")
     .save())
    batch_df.unpersist()


query = (df.writeStream
         .foreachBatch(write_batch)
         .option("checkpointLocation", f"{HDFS}/velib/checkpoints/fill_rate")
         .trigger(processingTime="30 seconds")
         .start())
query.awaitTermination()
