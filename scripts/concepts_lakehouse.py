import os
from neo4j import GraphDatabase

CONCEPTS = {
    "Demographie": ["patients", "fhir_patient"],
    "Soins cliniques": ["encounters", "conditions", "procedures", "observations", "allergies", "careplans",
                        "immunizations", "devices", "fhir_condition", "fhir_observation", "fhir_encounter",
                        "patients_par_genre", "encounters_par_classe", "top_conditions"],
    "Medicaments": ["medications", "supplies"],
    "Facturation et assurance": ["payers", "payer_transitions"],
    "Organisation": ["organizations", "providers"],
    "Genomique": ["dna_variants", "dna_par_gravite"],
    "Imagerie": ["imaging_studies", "dicom_metadata", "dicom_par_modalite"],
    "Donnees brutes FHIR": ["fhir_resources", "fhir_par_type"],
}
driver = GraphDatabase.driver("bolt://localhost:7687", auth=("neo4j", os.environ["NEO4J_PASSWORD"]))
with driver.session() as s:
    for c, names in CONCEPTS.items():
        s.run("MERGE (c:Concept {name:$c}) SET c.source='liste fermee'", c=c)
        for n in names:
            s.run("MATCH (c:Concept {name:$c}), (t:LHTable) WHERE t.name ENDS WITH ('.' + $n) "
                  "MERGE (t)-[r:HAS_CONCEPT]->(c) SET r.source='regle'", c=c, n=n)
    print("== CONTROLE")
    print("concepts :", s.run("MATCH (c:Concept) RETURN count(c) AS n").single()["n"], "(attendu 8)")
    print("liens HAS_CONCEPT :", s.run("MATCH ()-[r:HAS_CONCEPT]->() RETURN count(r) AS n").single()["n"])
    print("tables sans concept :", [r["n"] for r in s.run("MATCH (t:LHTable) WHERE NOT (t)-[:HAS_CONCEPT]->() RETURN t.name AS n")] or "aucune")
driver.close()
