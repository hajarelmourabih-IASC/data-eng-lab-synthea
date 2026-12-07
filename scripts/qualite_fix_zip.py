import glob, os
import duckdb
from neo4j import GraphDatabase

files = [f.replace("\\", "/") for f in glob.glob("export_lakehouse/**/*.parquet", recursive=True)]
con = duckdb.connect()
driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
with driver.session() as s:
    for n in ("patients", "payers"):
        t = "synthea." + n
        good = []
        for f in [f for f in files if f"/synthea/{n}/" in f and "/data/" in f]:
            typ = {r[0]: r[1] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{f}')").fetchall()}
            print(n, f.split("/")[-1][:40], "ZIP =", typ.get("ZIP"))
            if typ.get("ZIP") == "VARCHAR":
                good.append(f)
        src = "read_parquet([" + ",".join("'" + f + "'" for f in good) + "])"
        cols = [d[0] for d in con.execute(f"SELECT * FROM {src} LIMIT 0").description]
        res = con.execute("SELECT count(*), " + ", ".join(f'count("{c}")' for c in cols) + f" FROM {src}").fetchone()
        rows, nn = res[0], res[1:]
        miss = {c: round(100.0 * (rows - v) / rows, 2) for c, v in zip(cols, nn)}
        comp = round(100 - sum(miss.values()) / len(miss), 2)
        s.run("MATCH (t:LHTable {name:$t}) SET t.rows=$r, t.completude_pct=$c", t=t, r=rows, c=comp)
        s.run("UNWIND $i AS i MATCH (k:LHLakeColumn {id:$t + '.' + i.name}) SET k.missing_pct=i.m",
              t=t, i=[{"name": c, "m": m} for c, m in miss.items()])
        print(f"{t}: lignes={rows} completude={comp}")
driver.close()
