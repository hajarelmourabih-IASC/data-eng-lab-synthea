import glob, os
import duckdb
from neo4j import GraphDatabase

files = [f.replace("\\", "/") for f in glob.glob("export_lakehouse/**/*.parquet", recursive=True)]
driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
con = duckdb.connect()
done, skipped = 0, []
with driver.session() as s:
    tables = [r["n"] for r in s.run("MATCH (t:LHTable {layer:'silver'}) RETURN t.name AS n ORDER BY n")]
    for t in tables:
        schema, n = t.split(".", 1)
        fl = [f for f in files if f"/{schema}/{n}/" in f and "/data/" in f]
        if not fl:
            skipped.append(t)
            continue
        src = "read_parquet([" + ",".join("'" + f + "'" for f in fl) + "])"
        cols = [d[0] for d in con.execute(f"SELECT * FROM {src} LIMIT 0").description]
        sel = ", ".join(f'count("{c}")' for c in cols)
        res = con.execute(f"SELECT count(*), {sel} FROM {src}").fetchone()
        rows, nonnull = res[0], res[1:]
        miss = {c: (round(100.0 * (rows - v) / rows, 2) if rows else None) for c, v in zip(cols, nonnull)}
        known = [m for m in miss.values() if m is not None]
        comp = round(100 - sum(known) / len(known), 2) if known else None
        s.run("MATCH (t:LHTable {name:$t}) SET t.rows=$r, t.completude_pct=$c", t=t, r=rows, c=comp)
        s.run("UNWIND $items AS i MATCH (k:LHLakeColumn {id:$t + '.' + i.name}) SET k.missing_pct=i.m",
              t=t, items=[{"name": c, "m": m} for c, m in miss.items()])
        done += 1
        print(f"{t:36s} lignes={rows:>9}  completude={comp}")
    print("== CONTROLE")
    print("tables mesurees :", done, "| sans fichier :", skipped or "aucune")
    print("colonnes avec missing_pct :", s.run("MATCH (k:LHLakeColumn) WHERE k.missing_pct IS NOT NULL RETURN count(k) AS n").single()["n"])
driver.close()
