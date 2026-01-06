from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

def main():
    # Initialize Spark Session with Kafka connector
    spark = SparkSession.builder \
        .appName("KafkaGuitarReader") \
        .master("local[*]") \
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3") \
        .getOrCreate()

    # Set log level to WARN
    spark.sparkContext.setLogLevel("WARN")

    # Define schema for the JSON data
    schema = StructType([
        StructField("id", IntegerType(), True),
        StructField("model", StringType(), True),
        StructField("make", StringType(), True),
        StructField("guitarType", StringType(), True)
    ])

    # Read from Kafka topic
    # Assuming Kafka is running on localhost:9092
    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", "localhost:9092") \
        .option("subscribe", "guitars") \
        .option("startingOffsets", "earliest") \
        .load()

    # Convert binary value to string and parse JSON
    json_df = df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*")

    # Display the result to console
    query = json_df.writeStream \
        .outputMode("append") \
        .format("console") \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()
