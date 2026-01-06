from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split

def main():
    # Initialize Spark Session
    spark = SparkSession.builder \
        .appName("NetworkWordCount") \
        .master("local[*]") \
        .config("spark.sql.shuffle.partitions", "4") \
        .getOrCreate()

    # Set log level to WARN to reduce verbosity
    spark.sparkContext.setLogLevel("WARN")

    # Create DataFrame representing the stream of input lines from connection to localhost:9999
    lines = spark.readStream \
        .format("socket") \
        .option("host", "localhost") \
        .option("port", 9999) \
        .load()

    # Split the lines into words
    words = lines.select(
        explode(
            split(lines.value, " ")
        ).alias("word")
    )

    # Generate running word count
    word_counts = words.groupBy("word").count()

    # Start running the query that prints the running counts to the console
    query = word_counts.writeStream \
        .outputMode("complete") \
        .format("console") \
        .trigger(processingTime='2 seconds') \
        .start()

    query.awaitTermination()

if __name__ == "__main__":
    main()
