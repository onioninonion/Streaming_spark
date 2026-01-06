from cassandra.cluster import Cluster
import sys

def verify():
    try:
        cluster = Cluster(['127.0.0.1'])
        session = cluster.connect()
        
        print("Checking keyspaces...")
        keyspaces = session.execute("SELECT keyspace_name FROM system_schema.keyspaces")
        found_demo = False
        for row in keyspaces:
            if row.keyspace_name == 'demo':
                found_demo = True
                break
        
        if not found_demo:
            print("Keyspace 'demo' not found. Creating it...")
            session.execute("CREATE KEYSPACE demo WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1}")
        
        session.set_keyspace('demo')
        
        print("Checking tables...")
        tables = session.execute("SELECT table_name FROM system_schema.tables WHERE keyspace_name = 'demo'")
        found_guitars = False
        for row in tables:
            if row.table_name == 'guitars':
                found_guitars = True
                break
        
        if not found_guitars:
            print("Table 'guitars' not found. Creating it...")
            session.execute("CREATE TABLE guitars (id int PRIMARY KEY, model text, make text, guitarType text)")
        
        print("Querying data from demo.guitars...")
        rows = session.execute("SELECT * FROM guitars")
        count = 0
        for row in rows:
            print(row)
            count += 1
        print(f"Total rows found: {count}")
        
        cluster.shutdown()
    except Exception as e:
        print(f"Error: {e}")
        sys.exit(1)

if __name__ == "__main__":
    verify()
