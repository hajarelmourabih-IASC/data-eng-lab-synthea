import csv
from pathlib import Path

EVAL = Path(__file__).resolve().parent.parent / "annotations_eval.csv"
NOTES = {  # jeu: (v1, v2)
    "allergies.csv": ("oui", "oui"), "careplans.csv": ("oui", "partiel"), "conditions.csv": ("oui", "partiel"),
    "devices.csv": ("oui", "oui"), "dicom": ("non", "oui"), "dna": ("partiel", "oui"),
    "encounters.csv": ("oui", "oui"), "fhir/AllergyIntolerance": ("oui", "oui"), "fhir/CarePlan": ("partiel", "oui"),
    "fhir/CareTeam": ("oui", "oui"), "fhir/Claim": ("partiel", "oui"), "fhir/Condition": ("oui", "oui"),
    "fhir/Device": ("oui", "oui"), "fhir/DiagnosticReport": ("partiel", "partiel"),
    "fhir/DocumentReference": ("partiel", "oui"), "fhir/Encounter": ("oui", "partiel"),
    "fhir/ExplanationOfBenefit": ("oui", "oui"), "fhir/ImagingStudy": ("oui", "oui"),
    "fhir/Immunization": ("oui", "oui"), "fhir/Media": ("oui", "partiel"), "fhir/Medication": ("partiel", "partiel"),
    "fhir/MedicationAdministration": ("oui", "oui"), "fhir/MedicationRequest": ("oui", "oui"),
    "fhir/Observation": ("oui", "oui"), "fhir/Patient": ("oui", "partiel"), "fhir/Procedure": ("oui", "oui"),
    "fhir/Provenance": ("oui", "oui"), "imaging_studies.csv": ("oui", "oui"), "immunizations.csv": ("oui", "oui"),
    "medications.csv": ("oui", "oui"), "observations.csv": ("oui", "partiel"), "organizations.csv": ("oui", "oui"),
    "patients.csv": ("oui", "oui"), "payer_transitions.csv": ("partiel", "partiel"), "payers.csv": ("oui", "oui"),
    "procedures.csv": ("oui", "oui"), "providers.csv": ("oui", "oui"), "supplies.csv": ("partiel", "oui"),
}
with open(EVAL, encoding="utf-8-sig", newline="") as f:
    rows = list(csv.DictReader(f, delimiter=";"))
fields = list(rows[0].keys())
inconnus = [r["jeu"] for r in rows if r["jeu"] not in NOTES]
for r in rows:
    v1, v2 = NOTES.get(r["jeu"], ("", ""))
    if not r["v1_correct"].strip():
        r["v1_correct"] = v1
    if not r["v2_correct"].strip():
        r["v2_correct"] = v2
with open(EVAL, "w", encoding="utf-8-sig", newline="") as f:
    w = csv.DictWriter(f, fieldnames=fields, delimiter=";")
    w.writeheader()
    w.writerows(rows)
print(f"{len(rows)} lignes pre-remplies (brouillon a relire). Jeux sans note : {inconnus or 'aucun'}")
