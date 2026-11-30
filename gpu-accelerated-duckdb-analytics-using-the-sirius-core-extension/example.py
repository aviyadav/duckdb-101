import duckdb

con = duckdb.connect(":memory:")
con.execute("""
    CREATE VIEW lineitem AS
    SELECT * FROM read_parquet('data/lineitem.parquet')
""")

con.execute("INSTALL sirius")
con.execute("LOAD sirius")
rows = con.execute("""
    SELECT l_returnflag, SUM(l_quantity) AS total_quantity
    FROM lineitem
    GROUP BY l_returnflag
    ORDER BY l_returnflag
""").fetchall()

print(rows)
con.close()
