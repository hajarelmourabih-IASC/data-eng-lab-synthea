import csv, hashlib, io, json, re
from collections import defaultdict
from pathlib import Path
import boto3, pydicom

env = dict(l.strip().split("=", 1) for l in Path("infra/.env").read_text(encoding="utf-8").splitlines()
           if "=" in l and not l.startswith("#"))
s3 = boto3.client("s3", endpoint_url=f"http://localhost:{env.get('MINIO_PORT','63020')}",
    aws_access_key_id=env["MINIO_ICEBERG_ACCESS_KEY"], aws_secret_access_key=env["MINIO_ICEBERG_SECRET_KEY"],
    region_name="us-east-1")
UUID = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")

values = defaultdict(set)      # (jeu, colonne) -> identifiants distincts
count = defaultdict(int)       # (jeu, colonne) -> nombre d'identifiants
rows = defaultdict(int)
hashes = defaultdict(list)

def add(ds, col, text):
    v = str(text).strip().lower()
    for p in ("urn:uuid:",):
        v = v.removeprefix(p)
    v = v.split("/")[-1]
    if UUID.fullmatch(v):
        values[(ds, col)].add(v); count[(ds, col)] += 1

keys = [o["Key"] for p in s3.get_paginator("list_objects_v2").paginate(Bucket="landing", Prefix="synthea/")
        for o in p.get("Contents", [])]
for i, key in enumerate(keys, 1):
    body = s3.get_object(Bucket="landing", Key=key)["Body"].read()
    hashes[hashlib.sha256(body).hexdigest()].append(key)
    kind, name = key.split("/")[1], key.split("/")[-1]
    if kind in ("csv", "dna"):
        ds = name if kind == "csv" else "dna"
        for r in csv.DictReader(io.TextIOWrapper(io.BytesIO(body), encoding="utf-8")):
            rows[ds] += 1
            for col, v in r.items():
                if v and col: add(ds, col, v)
    elif kind == "fhir":
        for e in json.loads(body).get("entry", []):
            r = e["resource"]; ds = "fhir/" + r["resourceType"]
            for col, v in r.items():
                if isinstance(v, dict) and "reference" in v: add(ds, col, v["reference"])
    elif kind == "dicom":
        tags = pydicom.dcmread(io.BytesIO(body), stop_before_pixels=True, force=True)
        add("dicom", "PatientID", tags.get("PatientID", ""))
    if kind in ("dna", "dicom"):
        for u in set(UUID.findall(name.lower())):
            add("dna" if kind == "dna" else "dicom", "_nom_fichier", u)
    if i % 100 == 0: print(i, "/", len(keys), "fichiers lus", flush=True)

# Cles detectees automatiquement : colonnes CSV d'identifiants tous uniques
pk = {ds: (col, v) for (ds, col), v in values.items()
      if ds.endswith(".csv") and col == "Id" and len(v) == rows[ds]}
found = []
for (ds, col), v in values.items():
    if ds in pk and pk[ds][0] == col: continue
    for target, (_, ids) in pk.items():
        n = len(v & ids)
        if n and target != ds:
            found.append([ds, col, target, n, len(v), round(n / len(v), 4)])
good = [f for f in found if f[5] >= 0.95]

print("\n== CLES UNIQUES :", ", ".join(sorted(pk)))
print("\n== RELATIONS DECOUVERTES (score >= 0.95)")
for f in sorted(good): print(f"{f[0]}.{f[1]} -> {f[2]} : {f[3]}/{f[4]} ({f[5]:.2%})")
print("\n== CORRESPONDANCES PARTIELLES (a examiner)")
for f in sorted(found):
    if f[5] < 0.95: print(f"{f[0]}.{f[1]} -> {f[2]} : {f[3]}/{f[4]} ({f[5]:.2%})")
for ds in ("dna", "dicom"):
    print(f"\n{ds} : {'lien trouve' if any(f[0] == ds for f in good) else 'aucun lien confirme'}")

# Evaluation sur les 22 liens de reference
pat = "allergies careplans conditions devices encounters imaging_studies immunizations medications observations payer_transitions procedures supplies".split()
enc = "allergies careplans conditions devices imaging_studies immunizations medications observations procedures supplies".split()
ref = {(t + ".csv", "PATIENT", "patients.csv") for t in pat} | {(t + ".csv", "ENCOUNTER", "encounters.csv") for t in enc}
pred = {(f[0], f[1], f[2]) for f in good if f[0].endswith(".csv") and f[2] in ("patients.csv", "encounters.csv")}
ok = len(ref & pred)
print(f"\n== EVALUATION : rappel {ok}/{len(ref)} ({ok/len(ref):.1%}), precision {ok}/{len(pred)} ({ok/max(len(pred),1):.1%})")
print("Non retrouves :", sorted(ref - pred))
dups = [g for g in hashes.values() if len(g) > 1]
print(f"\n== DOUBLONS : {len(dups)} groupes sur {len(keys)} fichiers")
for g in dups[:10]: print("-", g)

j = json.dumps
quality = [[ds, col, count[(ds, col)] - len(values[(ds, col)]), len(values[(ds, col)])] for ds, (col, _) in pk.items()]
checked = [f for f in found if (f[0], f[1], f[2]) in ref]
Path("liens.cypher").write_text(f"""UNWIND {j(good)} AS x
MATCH (a:LHDataset {{name:x[0]}}), (b:LHDataset {{name:x[2]}})
MERGE (a)-[r:DISCOVERED_REFERENCE {{column:x[1]}}]->(b)
SET r.matched=x[3], r.tested=x[4], r.score=x[5], r.orphans=x[4]-x[3], r.method='auto_valeurs';
UNWIND {j(checked)} AS x
MATCH (:LHDataset {{name:x[0]}})-[r:REFERENCES {{column:x[1]}}]->(:LHDataset {{name:x[2]}})
SET r.score=x[5], r.orphans=x[4]-x[3], r.verified=(x[5]>=0.95);
UNWIND {j(quality)} AS x
MATCH (c:LHColumn {{id:x[0]+'.'+x[1]}})
SET c.is_key=true, c.duplicates=x[2], c.distinct_values=x[3];
""", encoding="utf-8")
print("\nFichier liens.cypher cree")
