from pyspark.sql import SparkSession
from pyspark.sql.functions import col, avg, count, desc
import json

def run_analytics():
    spark = SparkSession.builder \
        .appName("EcommerceAnalytics") \
        .master("spark://spark-master:7077") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0") \
        .getOrCreate()
    
    # Читаем данные из Kafka (вторичный кластер)
    df = spark.read \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "kafka-secondary-1:9092") \
        .option("subscribe", "shop.products.filtered") \
        .option("startingOffsets", "earliest") \
        .load()
    
    # Преобразуем JSON
    products_df = df.selectExpr("CAST(value AS STRING) as json")
    
    # Простая аналитика
    from pyspark.sql.functions import from_json
    import pyspark.sql.types as T
    
    schema = T.StructType([
        T.StructField("product_id", T.StringType()),
        T.StructField("name", T.StringType()),
        T.StructField("price", T.StructType([
            T.StructField("amount", T.DoubleType()),
            T.StructField("currency", T.StringType())
        ])),
        T.StructField("category", T.StringType()),
        T.StructField("sku", T.StringType())
    ])
    
    parsed_df = products_df.withColumn("data", from_json(col("json"), schema))
    
    # Аналитика по категориям
    analytics = parsed_df.select("data.*") \
        .groupBy("category") \
        .agg(
            avg("price.amount").alias("avg_price"),
            count("*").alias("product_count")
        ) \
        .orderBy(desc("product_count"))
    
    # Сохраняем в HDFS
    analytics.write \
        .mode("overwrite") \
        .parquet("hdfs://hadoop-namenode:9000/analytics/category_stats")
    
    spark.stop()
    print("Analytics completed and saved to HDFS")

if __name__ == "__main__":
    run_analytics()