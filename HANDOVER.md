# Projet : modele d'annotation intelligent oriente graphe pour Data Lakehouse

## Ce qui est fait
- Lakehouse : donnees Synthea (CSV, DNA, FHIR, DICOM) dans MinIO (bucket landing) ; tables Iceberg
  Silver et Gold dans MinIO (bucket lakehouse). Comptages Bronze = Silver verifies : 0 ecart sur 19 controles.
- Catalogue de metadonnees : data/metadata/synthea_metadata.json (38 jeux de donnees).
- Graphe Neo4j : 710 noeuds, 1 004 relations, dont 45 relations decouvertes par comparaison de valeurs.
- Qualite : valeurs manquantes, dates incoherentes, doublons DNA.
- Annotation LLM : llama3.2 (Ollama, local) sur les 38 jeux, a partir des seuls noms de colonnes.

## Ce qui reste pour la partie LLM
1. Relire les 38 descriptions et noter oui/non (colonne "correct" de annotations_llm.csv).
   Resultat attendu : nombre de oui sur 38.
2. Faire valider par l'encadrant la reference des colonnes sensibles de patients.csv (20 colonnes :
   SSN, DRIVERS, PASSPORT, FIRST, LAST, MAIDEN, ADDRESS, BIRTHDATE, CITY, STATE, COUNTY, ZIP, LAT, LON,
   BIRTHPLACE, RACE, ETHNICITY, GENDER, MARITAL, DEATHDATE).
3. Resultats obtenus sur patients.csv avec cette reference : regle par liste de noms = precision 100 %,
   rappel 40 % ; LLM = precision 89 %, rappel 80 %. A recalculer si la reference change.
4. Biais mesure : le modele recopie la forme de l'exemple du prompt.
   Exemple medical : 20 descriptions sur 38 contiennent "consultation".
   Exemple boutique : la quasi-totalite commence par "Catalogue des".
   Pistes : imposer un schema JSON a Ollama au lieu d'un exemple, ou essayer un autre modele.
5. Ecrire le paragraphe d'evaluation du rapport, avec les limites.

## Donnees d'annotation
- Dans Neo4j : proprietes llm_description, llm_keywords, llm_sensitive (et _v1 / _v2 si sauvegardees).
- Hors Neo4j : data/graph_full.json (graphe complet), annotations_llm.csv (derniere serie, exemple boutique).

## Recreer le projet chez toi
1. Installer Docker Desktop, Neo4j Desktop (instance vide) et Ollama, puis : ollama pull llama3.2
2. Graphe complet (suffit pour la partie LLM) :
       export NEO4J_PASSWORD='...'
       uv run --no-project --with neo4j python scripts/import_graph_full.py
   Doit afficher 710 noeuds et 1004 relations.
3. Annotation :
       OPENBLAS_NUM_THREADS=1 PYTHONIOENCODING=utf-8 uv run --no-project --with neo4j python scripts/annoter_llm.py
4. Lakehouse (optionnel, 66 Mo) : MinIO avec un bucket "lakehouse", puis
       uv run --no-project --with boto3 python scripts/lakehouse_io.py import
   Les metadonnees Iceberg contiennent le chemin s3a://lakehouse/lake/warehouse : garder ce nom de bucket.
5. Donnees brutes (optionnel, ~1 Go) : non incluses. Source : bucket public AWS synthea-open-data,
   via scripts/transfer_synthea_to_minio.py.

## Pieges rencontres
- Ollama manquait de memoire : contexte limite a 1024 (num_ctx) dans annoter_llm.py.
- Sans exemple de JSON dans le prompt, llama3.2 repond {}.
- Disque presque plein : verifier l'espace avant Spark ou Ollama.
- Ne jamais partager infra/.env (cles MinIO) ni le mot de passe Neo4j.

## Comment les donnees sont stockees dans MinIO
- Bucket landing (Bronze, donnees brutes) : synthea/csv (16 tables), synthea/dna (889 fichiers),
  synthea/fhir, synthea/dicom.
- Bucket lakehouse (Silver et Gold, tables Iceberg au format Parquet) :
  lake/warehouse/synthea/ = 19 tables Silver (16 CSV, dna_variants, fhir_resources, dicom_metadata),
  lake/warehouse/gold/ = 5 tables Gold (patients_par_genre, encounters_par_classe, top_conditions,
  fhir_par_type, dicom_par_modalite). Chaque table a un dossier data (Parquet) et metadata (Iceberg).
- Verification : scripts/verify_lakehouse.py, verify_counts.py, verify_gold.py.

## Ordre pour tout recreer (data-eng-lab deja installe)
1. Demarrer MinIO (Docker), creer les buckets landing et lakehouse.
2. Bronze : dezipper landing_synthea.zip (recu par Drive) et le charger dans le bucket landing,
   ou le retelecharger avec scripts/transfer_synthea_to_minio.py.
3. Silver et Gold : scripts/lakehouse_io.py import (tables exportees dans export_lakehouse/).
4. Graphe : scripts/import_graph_full.py (710 noeuds, 1004 relations), ou refaire la chaine
   graphe_final.py puis pipeline_graphe.py puis charger_doublons.py.
5. LLM : ollama pull llama3.2, puis scripts/annoter_llm.py.

## Mise a jour : evaluation de l'annotation LLM
- Feuille de notation : annotations_eval.csv (colonnes v1_correct et v2_correct : oui / partiel / non).
  Les notes sont un BROUILLON a relire (surtout les lignes "partiel" et "non").
- Scripts : scripts/evaluer_llm.py (export puis score), scripts/appliquer_notes.py (pre-remplissage).
- Resultats du brouillon : v1 (exemple medical) = 29 oui, 8 partiel, 1 non ; v2 (exemple boutique) = 29 oui, 9 partiel, 0 non.
- Biais de formulation : 'consultation' dans 20/38 descriptions (v1) ; 32/38 descriptions commencent par 'Catalogue' (v2).
- Reste a faire : relire les notes, faire valider la reference de colonnes sensibles par l'encadrant,
  idealement faire noter les 38 lignes par une 2e personne et calculer l'accord.

## Etat final du lakehouse et de l'annotation LLM
- MinIO : 23 tables Silver et 6 tables Gold (Iceberg), plus une table de demonstration demo.versions (versionnement).
- Image MinIO : pgsty/silo:latest (variante non officielle de MinIO, console SILO).
- Corrections : ZIP stocke en texte (patients, payers), tables FHIR aplaties, Gold DNA ajoute.
- Ordre des scripts :
  1. scripts/stage_dicom.py
  2. scripts/spark_lakehouse_s3.py (Bronze -> Silver et Gold, Spark dans Docker)
  3. scripts/corrections_lakehouse.py (Gold DNA, FHIR aplati, demo versionnement ; FIX_ZIP=1 pour le ZIP)
  4. verifications : verify_lakehouse.py, verify_counts.py, verify_gold.py (verify_gold.py se lance dans Docker, pyspark est absent hors conteneur)
  5. annotation LLM (Ollama avec llama3.2, Neo4j demarre) : annoter_llm.py (38 jeux), annoter_colonnes_lakehouse.py (239 colonnes), finir_llm_lakehouse.py gold
  6. notation : noter_interactif.py tables | echantillon | gold, normaliser_notes.py, puis finir_llm_lakehouse.py bilan
- Resultats de notation : tables 22 oui / 6 partiel / 1 non (29) ; echantillon de 30 colonnes 16 / 10 / 4 ; Gold v1 7 / 5 / 6 et Gold v2 9 / 7 / 2 (18 elements).
- Limites : reference de colonnes sensibles non validee par l'encadrant ; une seule execution de llama3.2 ; notation des tables et de l'echantillon faite avec l'aide d'un assistant puis relue ;
  echantillon de 30 colonnes sur 239 ; le LLM ne voit que les noms de colonnes et invente parfois des exemples de valeurs ; les concepts sont attribues par regle apres des essais LLM negatifs.
