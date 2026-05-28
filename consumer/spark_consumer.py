from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, when
from pyspark.sql.types import StructType, StringType, IntegerType, FloatType

spark = SparkSession.builder \
    .appName("HealthMonitor") \
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

schema = StructType() \
    .add("patient_id", StringType()) \
    .add("heart_rate", IntegerType()) \
    .add("temperature", FloatType()) \
    .add("systolic_bp", IntegerType()) \
    .add("diastolic_bp", IntegerType()) \
    .add("oxygen_saturation", IntegerType()) \
    .add("timestamp", StringType())

raw_stream = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", "127.0.0.1:9092") \
    .option("subscribe", "health_vitals") \
    .option("startingOffsets", "latest") \
    .load()

vitals = raw_stream.select(
    from_json(col("value").cast("string"), schema).alias("data")
).select("data.*")

alerts = vitals.withColumn("alert",
    when(col("heart_rate") > 100, "HIGH HEART RATE")
    .when(col("heart_rate") < 60, "LOW HEART RATE")
    .when(col("temperature") > 38.5, "FEVER")
    .when(col("systolic_bp") < 90, "LOW BP")
    .when(col("systolic_bp") > 140, "HIGH BP")
    .otherwise("NORMAL")
).filter(col("alert") != "NORMAL")

query = alerts.writeStream \
    .outputMode("append") \
    .format("console") \
    .option("truncate", False) \
    .start()

print("SUCCESS: Spark Streaming Started. Monitoring for alerts...")
query.awaitTermination()