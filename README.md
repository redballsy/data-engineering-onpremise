# Data Engineering On-Premise Stack

Pipeline de données distribué complet, simulé en local avec Docker.
Construit comme terrain d'entraînement avant une intégration en environnement on-premise réel.

## Architecture

```
Dataset COVID (source externe)
        ↓
┌─────────────────────────────────────────────────────────┐
│                    Apache Spark 3.5.6                   │
│              (traitement distribué, PySpark)            │
└──────────┬──────────────────────────────────────────────┘
           │
    ┌──────┴───────────────────────────────────┐
    │              │              │             │
    ▼              ▼              ▼             ▼
  MinIO        Cassandra       MongoDB        Iceberg
(stockage     (requêtes       (documents     (tables
 objet S3)     rapides)        JSON)          versionnées)
    │                                          │
    └──────────────────────────────────────────┘
                       │
                    Nessie
              (catalogue Git-like)
                       │
                    Kafka
           (streaming temps réel)
```

## Stack technique

| Composant | Version | Rôle |
|---|---|---|
| Apache Spark | 3.5.6 | Moteur de traitement distribué |
| MinIO | latest | Stockage objet compatible S3 |
| Apache Cassandra | 4.1 | Base NoSQL wide-column |
| MongoDB | 7.0 | Base documentaire JSON |
| Apache Kafka | 7.5.0 | Bus de messages streaming |
| Apache Iceberg | 1.5.0 | Format de table transactionnel |
| Project Nessie | 0.76.0 | Catalogue de données Git-like |
| ZooKeeper | 7.5.0 | Coordination du cluster Kafka |
| Docker | - | Conteneurisation et orchestration locale |

## Pipelines construits

### 1. Pipeline Batch (Phase 3)
- Ingestion du dataset COVID-19 (JHU CSSE) depuis une URL publique
- Transformation wide → long avec PySpark (dépivotage de 1000+ colonnes de dates)
- Partitionnement physique par pays (pays=France/, pays=Maroc/...)
- Écriture en Parquet dans MinIO avec partition pruning

### 2. Pipeline Multi-sink (Phase 3+)
- Lecture depuis MinIO
- Écriture dans Cassandra (requêtes rapides par pays/date)
- Écriture dans MongoDB (documents enrichis)

### 3. Pipeline Streaming (Phase 4)
- Producteur Kafka simulant des rapports d'infection en temps réel
- Spark Structured Streaming avec agrégation par fenêtre de 10 secondes
- Écriture des agrégats dans MongoDB
- Dashboard temps réel en Python

### 4. Lakehouse Iceberg + Nessie (Phase 4+)
- Création de tables Iceberg gérées par Nessie
- Versioning Git-like des données (commit, branche, historique)
- Time travel : requêter les données à une date passée
- Stockage physique dans MinIO

## Lancer le cluster

```bash
# Cloner le dépôt
git clone https://github.com/redballsy/data-engineering-onpremise
cd data-engineering-onpremise

# Lancer tous les services
docker-compose up -d

# Lancer uniquement les services essentiels (recommandé sur 12 GB RAM)
docker-compose up -d spark-master spark-worker jupyter minio nessie
```

## Accès aux interfaces

| Interface | URL |
|---|---|
| Jupyter Lab | http://localhost:8888 (token: spark123) |
| Spark Master UI | http://localhost:8080 |
| MinIO Console | http://localhost:9001 (minioadmin/minioadmin) |
| Nessie UI | http://localhost:19120 |

## Structure du projet

```
spark-local/
├── docker-compose.yml      # Définition de tous les services
├── Dockerfile              # Image Jupyter personnalisée
├── README.md               # Ce fichier
└── notebooks/
    ├── test_cluster.py                      # Test de connexion Spark
    ├── projet_semaine3_partitionnement.py   # Pipeline batch COVID
    └── ...                                  # Autres notebooks par phase
```

## Concepts maîtrisés

- Traitement distribué : CAP theorem, partitionnement, réplication
- Batch processing : pipeline Spark, transformations wide→long, partitionBy
- Streaming : Kafka producers/consumers, Spark Structured Streaming, micro-batch
- Stockage objet : protocole S3A, buckets, partition pruning
- NoSQL : Cassandra (wide-column, CQL), MongoDB (documents, MQL)
- Lakehouse : Apache Iceberg, Nessie, time travel, versioning des données
- Docker : conteneurisation, réseaux bridge, volumes persistants, gestion RAM

## Environnement de développement

- OS : Windows 11 + Docker Desktop (WSL2)
- RAM : 12 GB
- Simulation on-premise : cluster Spark standalone (master + 1 worker)
