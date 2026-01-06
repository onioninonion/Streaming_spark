from cassandra.cluster import Cluster
import sys

def create():
    try:
        cluster = Cluster(['127.0.0.1'])
        session = cluster.connect()
        session.execute("CREATE KEYSPACE IF NOT EXISTS demo WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
        session.set_keyspace('demo')
        session.execute("DROP TABLE IF EXISTS guitars")
        session.execute("""
            create table guitars ( 
                id text, 
                model text, 
                make text, 
                guitarType text, 
                primary key (id, model)
            ) with clustering order by (model desc);
        """)
        print("Table 'guitars' recreated successfully in keyspace 'demo'.")
        cluster.shutdown()
    except Exception as e:
        print(f"Error: {e}")

if __name__ == "__main__":
    create()
