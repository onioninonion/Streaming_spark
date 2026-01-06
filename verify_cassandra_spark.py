from pyspark.sql import SparkSession
import sys

def verify():
    packages = [
        "com.datastax.spark:spark-cassandra-connector_2.12:3.5.0"
    ]
    
    spark = SparkSession.builder \
        .appName("CassandraVerifier") \
        .master("local[*]") \
        .config("spark.jars.packages", ",".join(packages)) \
        .config("spark.cassandra.connection.host", "localhost") \
        .config("spark.sql.extensions", "com.datastax.spark.connector.CassandraSparkExtensions") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    try:
        print("Reading from Cassandra demo.guitars...")
        df = spark.read \
            .format("org.apache.spark.sql.cassandra") \
            .option("keyspace", "demo") \
            .option("table", "guitars") \
            .load()
        
        df.show()
        print(f"Total count: {df.count()}")
    except Exception as e:
        print(f"Error reading from Cassandra: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    verify()
