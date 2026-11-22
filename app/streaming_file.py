from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, window, sum, count
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType
)

spark = SparkSession.builder.appName("StreamingTanpaKafka").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("id_transaksi", StringType(), True),
    StructField("produk", StringType(), True),
    StructField("jumlah", IntegerType(), True),
    StructField("harga", LongType(), True),
    StructField("event_time", StringType(), True)
])

data = (
    spark.readStream
    .schema(schema)
    .json("/opt/spark-input")
)

transaksi = (
    data
    .withColumn("waktu", to_timestamp(col("event_time"), "yyyy-MM-dd'T'HH:mm:ss"))
    .withColumn("total", col("jumlah") * col("harga"))
    .filter(col("waktu").isNotNull())
)

#TUMBLING WINDOW: durasi 10 detik, pergeseran default 10 detik
hasil = (
    transaksi
    .groupBy(window(col("waktu"), "10 seconds"))
    .agg(
        count("*").alias("jumlah_transaksi"),
        sum("total").alias("total_penjualan")
    )
)

query = (
    hasil.writeStream
    .outputMode("update")
    .format("console")
    .option("truncate", "false")
    .option("checkpointLocation", "/opt/spark-checkpoint/file-tumbling")
    .trigger(processingTime="5 seconds")
    .start()
)

query.awaitTermination()
