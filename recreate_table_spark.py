from pyspark.sql import SparkSession

def recreate():
    packages = [
        "com.datastax.spark:spark-cassandra-connector_2.12:3.5.0"
    ]
    
    spark = SparkSession.builder \
        .appName("CassandraTableCreator") \
        .master("local[*]") \
        .config("spark.jars.packages", ",".join(packages)) \
        .config("spark.cassandra.connection.host", "localhost") \
        .config("spark.sql.extensions", "com.datastax.spark.connector.CassandraSparkExtensions") \
        .config("spark.sql.catalog.mycatalog", "com.datastax.spark.connector.datasource.CassandraCatalog") \
        .getOrCreate()

    try:
        print("Recreating table using Spark SQL...")
        # Spark SQL doesn't support all Cassandra-specific options like clustering order in CREATE TABLE directly sometimes,
        # but let's try the standard way.
        
        spark.sql("DROP TABLE IF EXISTS mycatalog.demo.guitars")
        
        # Using the catalog, we can create the table.
        # Note: Spark SQL might not support 'WITH CLUSTERING ORDER BY' directly in some versions/connectors via standard SQL.
        # If it fails, we will try another way.
        
        spark.sql("""
            CREATE TABLE mycatalog.demo.guitars (
                id STRING,
                model STRING,
                make STRING,
                guitarType STRING
            ) USING cassandra
            PARTITIONED BY (id)
        """)
        
        # Note: The 'model' as clustering key and order might need to be set via table properties if standard SQL fails.
        # For now, let's try to get the basic structure right.
        
        print("Table recreated (basic structure).")
        
    except Exception as e:
        print(f"Error: {e}")
    finally:
        spark.stop()

if __name__ == "__main__":
    recreate()
