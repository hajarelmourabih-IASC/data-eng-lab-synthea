"""Etape 2 : annotation semantique par LLM.

Entree : data/metadata/synthea_metadata.json (etape 1)
Sortie : data/metadata/synthea_metadata_enriched.json

Le LLM ne recoit QUE : nom de table, noms de colonnes, types, nb de lignes,
indices de references. Jamais de lignes de patients.

Necessite la variable ANTHROPIC_API_KEY.
"""
import json
import os
import re
import sys
from pathlib import Path

import anthropic

ROOT = Path(__file__).resolve().parent.parent
META = ROOT / "data" / "metadata"
SRC = META / "synthea_metadata.json"
DST = META / "synthea_metadata_enriched.json"
MODEL = os.getenv("ANNOTATION_MODEL", "claude-sonnet-5-5")

if "ANTHROPIC_API_KEY" not in os.environ:
    sys.exit("Definis ANTHROPIC_API_KEY (export ANTHROPIC_API_KEY=...)")

client = anthropic.Anthropic()

SYSTEM = (
    "Tu es un expert en donnees de sante et en catalogage de data lakes. "
    "On te donne le schema technique d'un fichier (jamais ses donnees). "
    "Reponds UNIQUEMENT par un objet JSON valide, sans texte autour, avec les cles : "
    '"domain" (str), "concept" (str), "keywords" (liste de 4 a 8 str), '
    '"description" (1 a 2 phrases en francais), '
    '"column_concepts" (objet nom_de_colonne -> concept metier court), '
    '"relations" (liste d\'objets {"subject","predicate","object"} en francais, '
    'ex: {"subject":"Patient","predicate":"presente","object":"Condition"}).'
)


def schema_only(entry: dict) -> dict:
    return {
        "file": entry["file"],
        "rows": entry["rows"],
        "columns": [{"name": c["name"], "type": c["type"]} for c in entry["columns"]],
        "reference_hints": entry.get("reference_hints", []),
    }


def parse_json(text: str) -> dict:
    text = re.sub(r"^```(?:json)?|```$", "", text.strip(), flags=re.M).strip()
    return json.loads(text)


catalog = json.loads(SRC.read_text(encoding="utf-8"))
enriched = []

for entry in catalog:
    payload = json.dumps(schema_only(entry), ensure_ascii=False)
    print(f"  annotation de {entry['file']} ...", flush=True)
    resp = client.messages.create(
        model=MODEL,
        max_tokens=1500,
        system=SYSTEM,
        messages=[{"role": "user", "content": payload}],
    )
    text = "".join(b.text for b in resp.content if b.type == "text")
    try:
        annotation = parse_json(text)
    except json.JSONDecodeError:
        print(f"    JSON invalide pour {entry['file']}, annotation vide")
        annotation = {"error": "invalid_json", "raw": text[:500]}
    enriched.append({**entry, "annotation": annotation})

DST.write_text(json.dumps(enriched, indent=2, ensure_ascii=False), encoding="utf-8")
print(f"\nTERMINE -> {DST}")
