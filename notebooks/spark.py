from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    BooleanType
)

from hdfs import InsecureClient


def write_batch_to_hdfs(batch_df, batch_id):

    if batch_df.isEmpty():
        return

    client = InsecureClient("http://namenode:9870", user="spark")


    csv_data = batch_df.toPandas().to_csv(index=False)

    hdfs_path = f"/user/spark/weather_output/batch_{batch_id}.csv"

    with client.write(hdfs_path, overwrite=True, encoding="utf-8") as writer:
        writer.write(csv_data)

    print(f"Batch {batch_id} écrit dans HDFS : {hdfs_path}")


def main():

    spark = (
        SparkSession.builder
        .appName("WeatherKafkaSparkStreaming")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    weather_schema = StructType([
        StructField("time", StringType(), True),
        StructField("temperature", DoubleType(), True),
        StructField("windspeed", DoubleType(), True),
        StructField("winddirection", DoubleType(), True),
        StructField("temp_f", DoubleType(), True),
        StructField("high_wind_alert", BooleanType(), True)
    ])

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:9092")
        .option("subscribe", "weather_transformed")
        .load()
    )

    weather_df = (
        kafka_df
        .selectExpr("CAST(value AS STRING)")
        .select(from_json(col("value"), weather_schema).alias("data"))
        .select("data.*")
    )

    query = (
        weather_df.writeStream
        .outputMode("append")
        .foreachBatch(write_batch_to_hdfs)
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
