import json, sys
from pathlib import Path

p = Path(__file__).resolve().parent.parent / "data/metadata/synthea_metadata.json"
entries = json.loads(p.read_text(encoding="utf-8"))
print(f"{len(entries)} entrées\n")
for e in entries:
    print(f"- {str(e.get('file')):40s} format={e.get('format')}")
if len(sys.argv) > 1:
    for e in entries:
        if sys.argv[1].lower() in str(e.get("file", "")).lower() or sys.argv[1].lower() == str(e.get("format", "")).lower():
            print("\n=== DÉTAIL :", e.get("file"))
            print(json.dumps(e, indent=2, ensure_ascii=False)[:4000])
            break
