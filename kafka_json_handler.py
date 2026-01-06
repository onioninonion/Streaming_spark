import json
import sys
from kafka import KafkaProducer
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType

TOPIC = 'guitars'
BOOTSTRAP_SERVERS = 'localhost:9092'

def produce():
    print(f"Starting producer for topic '{TOPIC}'...")
    producer = KafkaProducer(
        bootstrap_servers=[BOOTSTRAP_SERVERS],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    
    guitar_data = {
        "id": "1", 
        "model": "Stratocaster", 
        "make": "Fender", 
        "guitarType": "Electric"
    }

    try:
        producer.send(TOPIC, guitar_data)
        producer.flush()
        print(f"Successfully produced: {guitar_data}")
    except Exception as e:
        print(f"Error producing: {e}")
    finally:
        producer.close()

def consume(to_cassandra=False):
    print(f"Starting consumer for topic '{TOPIC}'...")
    
    packages = [
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3",
        "com.datastax.spark:spark-cassandra-connector_2.12:3.5.0"
    ]
    
    builder = SparkSession.builder \
        .appName("KafkaGuitarReader") \
        .master("local[*]") \
        .config("spark.jars.packages", ",".join(packages))
    
    if to_cassandra:
        builder = builder \
            .config("spark.cassandra.connection.host", "localhost") \
            .config("spark.sql.extensions", "com.datastax.spark.connector.CassandraSparkExtensions") \
            .config("spark.sql.catalog.mycatalog", "com.datastax.spark.connector.datasource.CassandraCatalog")

    spark = builder.getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    schema = StructType([
        StructField("id", StringType(), True),
        StructField("model", StringType(), True),
        StructField("make", StringType(), True),
        StructField("guitarType", StringType(), True)
    ])

    df = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", BOOTSTRAP_SERVERS) \
        .option("subscribe", TOPIC) \
        .option("startingOffsets", "earliest") \
        .load()

    json_df = df.selectExpr("CAST(value AS STRING)") \
        .select(from_json(col("value"), schema).alias("data")) \
        .select("data.*") \
        .withColumnRenamed("guitarType", "guitartype")

    if to_cassandra:
        print("Streaming data to Cassandra table 'guitars' in keyspace 'demo'...")
        query = json_df.writeStream \
            .format("org.apache.spark.sql.cassandra") \
            .option("checkpointLocation", "checkpoint_cassandra") \
            .option("keyspace", "demo") \
            .option("table", "guitars") \
            .outputMode("append") \
            .start()
    else:
        query = json_df.writeStream \
            .outputMode("append") \
            .format("console") \
            .start()

    query.awaitTermination()

if __name__ == "__main__":
    if len(sys.argv) < 2:
        print("Usage: python kafka_json_handler.py [produce|consume|consume-cassandra]")
    elif sys.argv[1] == "produce":
        produce()
    elif sys.argv[1] == "consume":
        consume()
    elif sys.argv[1] == "consume-cassandra":
        consume(to_cassandra=True)
    else:
        print("Invalid argument. Use 'produce', 'consume', or 'consume-cassandra'.")
