# UrgenceNet.ma — Pipeline Big Data (Jalon 1 : Parties 1, 2 et 3)

Pipeline Big Data pédagogique pour le réseau hospitalier fictif **UrgenceNet.ma** (40 établissements répartis à Casablanca, Rabat, Marrakech et Tanger).  
Toutes les données utilisées sont **100 % synthétiques** à usage pédagogique ; les identifiants patients sont des pseudonymes (`P-XXXXX`) sans lien avec des personnes ou établissements réels.

> **Périmètre du Jalon 1** :
> - **Partie 1** : cluster Docker Compose reproductible (Kafka KRaft, Spark `3.5.5` Master + 2 Workers + History Server, MinIO, JupyterLab), vérifications `T01`–`T06`.
> - **Phase 3 (Données & Bronze)** : `data/reference/facilities.json` (40 établissements) et `producer.py` (remplacements créés par l'étudiant), génération de `50 000` événements (`12 250` passages), validation qualité et dépôt dans `lake/bronze/history/`.
> - **Partie 2 (SparkCore / RDD)** : chargement S3A via `sc.textFile()`, agrégations `reduceByKey` / `aggregateByKey`, priorités sur `TRIAGED`, Top 5 établissements (`takeOrdered`), lineage `toDebugString()` et captures DAG/Stages.
> - **Partie 3 (Spark SQL / DataFrames)** : schémas `StructType` explicites sans inférence, calculs DataFrame et SQL, jointure avec `facilities.json`, benchmark UDF `wait_band` vs `when`/`otherwise`, auto-jointure `ARRIVED`–`CARE_STARTED`, dédoublonnage `dropDuplicates(['visit_id', 'status'])`, écriture Parquet Silver partitionnée par `city` dans `lake/silver/urgences_history/`, plan `explain(True)` (`BroadcastHashJoin`) et benchmark RDD vs DataFrame.
> - **Extensibilité Parties 4–6** : topic Kafka `urgences` (3 partitions), chemins Medallion (`bronze/urgences_raw/`, `silver/urgences_clean/`, `gold/kpi_facility_10min/`, `gold/graph_analysis/`, `checkpoints/`) et schémas déjà prêts sans implémenter les Parties 4–6 à ce jalon.

---

## 1. Versions vérifiées des composants

| Composant | Version / Image | Rôle |
|---|---|---|
| Apache Spark | `3.5.5` (`apache/spark:3.5.5-scala2.12-java17-python3-ubuntu`) | 1 Master + 2 Workers standalone + History Server |
| Python (conteneurs Spark/Jupyter) | `3.10.12` | Exécution PySpark homogène Driver / Executors |
| Java / Scala | OpenJDK `17.0.14` / Scala `2.12.18` | JVM Spark et compatibilité future GraphX |
| Hadoop / connecteur S3A | Hadoop `3.3.4` (`hadoop-aws-3.3.4.jar`, `aws-java-sdk-bundle-1.12.262.jar`) | Lecture/écriture `s3a://lake/...` vers MinIO |
| Apache Kafka | `3.9.0` (`apache/kafka:3.9.0`, mode KRaft) | Bus de messages sans ZooKeeper, topic `urgences` (3 partitions) |
| MinIO + client `mc` | `cgr.dev/chainguard/minio:latest` (`RELEASE.2026-11-16T00-11-40Z`) & `cgr.dev/chainguard/minio-client:latest` | Data Lake S3-compatible (bucket `lake`) |
| JupyterLab | `4.3.5` | Notebooks PySpark connectés au cluster Spark |
| Dépendances Python image | `boto3==1.35.99`, `kafka-python==2.1.5`, `pytest==8.3.5`, `pandas==2.2.3`, `pyarrow==18.1.0` | Vérifications, Kafka, tests et exploration |

> **Note d'implémentation sur MinIO** : les dépôts publics historiques `minio/minio` et `minio/mc` n'étant plus distribués sur Docker Hub / Quay, ce projet utilise les images publiques maintenues par Chainguard construites depuis le code source open-source de MinIO.

---

## 2. Prérequis

- Docker Engine (`>= 24`) et Docker Compose v2 (`docker compose version`)
- Accès réseau lors du premier `docker compose build` (téléchargement des images, des JARs `hadoop-aws` / `aws-java-sdk-bundle` et des paquets Python)
- ~4 Go de RAM disponibles (chaque Spark Worker est configuré par défaut à `2` cœurs et `1536m`)

---

## 3. Parcours complet reproductible (Jalon 1 : Parties 1 à 3)

### Étape 0 — Configuration (facultatif)

Les valeurs locales par défaut fonctionnent directement. Pour personnaliser un port ou un identifiant :

```bash
cp .env.example .env
```

### Étape 1 — Démarrer l'environnement Docker (Partie 1)

```bash
docker compose up -d --build
```

Démarre Kafka (KRaft), crée le topic `urgences` (3 partitions), démarre MinIO, crée le bucket `lake`, lance Spark Master + 2 Workers + Spark History Server et JupyterLab.

### Étape 2 — Vérifier le cluster, MinIO et Kafka (`T01`–`T06`)

```bash
./scripts/00_verify_partie1.sh
```

### Étape 3 — Générer l'historique synthétique et valider sa qualité (`T07`)

Commande standard du sujet (écrit `./urgences_history.jsonl`) :

```bash
python3 producer.py --mode file --n 50000
```

Ou via le script du pipeline (écrit dans `data/generated/urgences_history.jsonl`) :

```bash
./scripts/01_generate_history.sh
python3 scripts/validate_dataset.py \
  --facilities data/reference/facilities.json \
  --events data/generated/urgences_history.jsonl \
  --save-json reports/evidence/phase3_data_validation.json
```

### Étape 4 — Déposer l'historique dans la couche Bronze MinIO (`T08`)

```bash
./scripts/02_upload_bronze.sh
```

Vérifie la présence de `lake/bronze/history/urgences_history.jsonl` via `mc ls --recursive local/lake/`.

### Étape 5 — Exécuter les analyses RDD de la Partie 2 (`T09`–`T10`)

```bash
docker compose exec -T jupyter python3 /workspace/scripts/03_part2_rdd.py \
  | tee reports/evidence/partie2_rdd_output.txt
```

Produit les tableaux par ville, priorités (`TRIAGED`), Top 5 établissements, le lineage `toDebugString()` et enregistre les résultats dans `reports/evidence/partie2_rdd_results.json`.

### Étape 6 — Exécuter les analyses DataFrame/SQL et écrire le Parquet Silver de la Partie 3 (`T11`–`T18`)

```bash
docker compose exec -T jupyter python3 /workspace/scripts/04_part3_dataframes.py \
  | tee reports/evidence/partie3_dataframes_output.txt
```

Vérifier ensuite les couches Bronze et Silver partitionnées par ville dans MinIO :

```bash
docker compose exec -T jupyter mc ls --recursive local/lake/ \
  | tee reports/evidence/partie3_minio_mc_ls.txt
```

### Étape 7 — Exécuter la suite complète de tests automatisés

```bash
docker compose exec -T jupyter pytest -v /workspace/tests
```

### Étape 8 — Compiler le rapport LaTeX en PDF (via Docker TeX Live)

```bash
./scripts/build_report_pdf.sh
```

Génère `reports/latex/report_parties_1_2_3.pdf` sans nécessiter d'installation locale de TeX Live.

---

## 4. Fichiers de données synthétiques (remplacements créés par l'étudiant)

> **Avertissement de transparence** : le PDF du cours référence `producer.py` et `facilities.json`, qui n'étaient pas fournis dans le dépôt initial. Les deux fichiers présents dans ce dépôt sont des **implémentations de remplacement créées par l'étudiant**, conformes aux spécifications du PDF (champs, types, cycle de vie, volumes, taux de doublons et de retards). Ils ne contiennent ni hôpitaux réels ni données médicales réelles.

### 4.1 Rôle et interfaces CLI

- **`data/reference/facilities.json`** : tableau JSON valide (RFC 8259) de **40 établissements synthétiques** (`F-001` à `F-040`) répartis sur Tanger (`GHT-Nord`, 10), Casablanca (`GHT-Atlantique`, 12, incluant `F-012`), Rabat (`GHT-Atlantique`, 9, incluant `F-031` en tant que `CHU`) et Marrakech (`GHT-Sud`, 9), couvrant les 4 types (`CHU`, `HOPITAL_REGIONAL`, `CLINIQUE`, `CENTRE_SANTE`) dans chaque ville.
- **`producer.py`** :
  - Mode historique (`Python >= 3.10`, bibliothèque standard uniquement) :
    ```bash
    python3 producer.py --mode file --n 50000
    ```
  - Mode streaming Kafka (requiert `kafka-python`, préinstallé dans le conteneur `jupyter`) :
    - Dans le réseau Docker (`kafka:9092` par défaut) :
      ```bash
      docker compose exec jupyter python3 /workspace/producer.py --mode kafka --rate 20
      ```
    - Depuis la machine hôte (`localhost:9092`) :
      ```bash
      python3 producer.py --mode kafka --rate 20 --bootstrap-servers localhost:9092
      ```
    - Arrêt propre par `Ctrl+C` (option `--max-events N` disponible pour les tests).

### 4.2 Hypothèses documentées

1. **Format JSON de `facilities.json`** : tableau JSON standard de 40 objets, lisible par `json.load()` et par PySpark via `spark.read.option("multiLine", "true").schema(FACILITIES_SCHEMA).json(...)`.
2. **Cohérence temporelle intra-visite** : chaque passage suit `ARRIVED → TRIAGED → CARE_STARTED → DISCHARGED|TRANSFERRED` avec `t_arrived < t_triaged < t_care_started < t_end` et `t_care_started - t_arrived == wait_minutes` minutes exactement.
3. **Simulation des doublons (~2 %)** : `1 000` doublons exacts sur `50 000` événements (`2,00 %`), réémis 5 à 30 s après l'original (même `visit_id`, même `status`, mêmes champs), laissant `49 000` événements uniques soit `12 250` passages distincts.
4. **Simulation et mesure des retards (~5 %, jusqu'à 15 min)** : en mode fichier, `5 %` des événements uniques ont leur ordre d'émission retardé de `90` à `900` secondes avant tri par instant d'arrivée ; la validation mesure le retard hors ordre (`max_seen_event_time - event_time`) sur les événements uniques. En mode Kafka, les événements normaux utilisent l'horodatage UTC courant et ~`5 %` sont antidatés de `90` à `900` secondes.

---

## 5. Structure du dépôt

```text
UrgenceNet.ma/
├── docker-compose.yml               # Kafka KRaft, Spark (Master + 2 Workers + History), MinIO, Jupyter
├── .env.example                     # Configuration centralisée (ports, identifiants locaux, topic, bucket)
├── producer.py                      # Générateur synthétique (remplacement étudiant, modes file & kafka)
├── requirements.txt                 # Dépendances Python épinglées (image Spark/Jupyter)
├── config/
│   ├── spark-defaults.conf          # EventLog Spark, History Server, timezone UTC
│   └── minio.env.example            # Exemple de variables MinIO
├── infrastructure/
│   └── spark/Dockerfile             # Image Spark 3.5.5 + Hadoop S3A 3.3.4 + mc + JupyterLab
├── data/
│   ├── reference/facilities.json    # Référentiel synthétique de 40 établissements (remplacement étudiant)
│   └── generated/                   # urgences_history.jsonl généré localement (non versionné)
├── src/
│   ├── common/
│   │   ├── schemas.py               # Schémas StructType explicites
│   │   ├── spark_session.py         # Fabrique SparkSession (standalone + S3A + UTC)
│   │   └── storage.py               # Chemins Medallion Bronze/Silver/Gold/Checkpoints
│   └── batch/
│       ├── rdd_analysis.py          # Fonctions SparkCore / RDD (Partie 2)
│       └── dataframe_analysis.py    # Fonctions Spark SQL / DataFrames (Partie 3)
├── scripts/
│   ├── 00_check_environment.py      # Vérification SparkSession, S3A MinIO et Kafka
│   ├── 00_verify_partie1.sh         # Validation automatisée T01–T06
│   ├── 01_generate_history.sh       # Génération de data/generated/urgences_history.jsonl
│   ├── 02_upload_bronze.sh          # Dépôt dans MinIO lake/bronze/history/
│   ├── 03_part2_rdd.py              # Exécution complète Partie 2 + preuves
│   ├── 04_part3_dataframes.py       # Exécution complète Partie 3 + Parquet Silver + benchmarks
│   ├── validate_dataset.py          # Validation qualité (10 règles PDF + référentiel)
│   ├── capture_screenshot.mjs       # Capture authentique des interfaces Web (Chromium headless)
│   └── build_report_pdf.sh          # Compilation reproductible du rapport LaTeX via Docker TeX Live
├── notebooks/
│   ├── 01_partie1_cluster_check.ipynb
│   ├── 02_partie2_rdd.ipynb
│   └── 03_partie3_dataframes.ipynb
├── tests/
│   ├── test_schema.py
│   ├── test_data_quality.py
│   └── test_batch_logic.py
└── reports/
    ├── evidence/                    # Captures UI et sorties réelles d'exécution
    ├── figures/                     # Figures du rapport
    └── latex/
        ├── report_parties_1_2_3.tex # Source LaTeX du rapport Jalon 1
        └── report_parties_1_2_3.pdf # Rapport PDF compilé
```

---

## 6. Accès aux interfaces locales

| Interface | URL locale | Identifiants par défaut |
|---|---|---|
| Spark Master UI | `http://127.0.0.1:8080` | Aucun |
| Spark Worker 1 UI | `http://127.0.0.1:8081` | Aucun |
| Spark Worker 2 UI | `http://127.0.0.1:8082` | Aucun |
| Spark History Server | `http://127.0.0.1:18080` | Aucun |
| Spark Application UI (session active) | `http://127.0.0.1:4040` | Aucun |
| MinIO Console | `http://127.0.0.1:9001` | `minioadmin` / `minioadmin123` |
| MinIO API S3 | `http://127.0.0.1:9000` | `minioadmin` / `minioadmin123` |
| JupyterLab | `http://127.0.0.1:8888/?token=urgencenet` | Token : `urgencenet` |
| Kafka (accès hôte) | `localhost:9092` | Aucun (`kafka:9092` dans Docker) |

---

## 7. Arrêt et nettoyage

```bash
# Arrêter les conteneurs en conservant les volumes (MinIO, Kafka, event logs)
docker compose down

# Arrêt complet et réinitialisation de tous les volumes
docker compose down -v
```

---

## 8. Dépannage

- **Port local déjà occupé (`8080`, `8888`, `9000`, `9001`, `9092`)** : copier `.env.example` vers `.env` et ajuster les variables `*_PORT`.
- **Erreur de connexion Kafka depuis l'hôte** : passer `--bootstrap-servers localhost:9092` (`kafka:9092` n'est résolu qu'à l'intérieur du réseau Docker).
- **Lister les couches du Data Lake MinIO** :
  ```bash
  docker compose exec jupyter mc ls --recursive local/lake/
  ```
- **Reconstruire proprement l'image Spark/Jupyter** :
  ```bash
  docker compose build --no-cache spark-master && docker compose up -d
  ```
