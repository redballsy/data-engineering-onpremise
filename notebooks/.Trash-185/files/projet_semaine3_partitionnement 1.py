# =============================================================================
# PROJET SEMAINE 3 - Pipeline de partitionnement avec PySpark
# =============================================================================
# Objectif : ingerer un vrai dataset (cas COVID confirmes, source JHU CSSE),
# le transformer avec Spark sur ton cluster local, et OBSERVER concretement
# comment les donnees se distribuent entre partitions.
#
# A executer dans un notebook Jupyter connecte au cluster
# (http://localhost:8888/lab?token=spark123)
# =============================================================================


# -----------------------------------------------------------------------
# ETAPE 1 - Connexion au cluster
# -----------------------------------------------------------------------
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("covid-partitioning-project")
    .master("spark://spark-master:7077")
    .config("spark.executor.memory", "2g")
    .config("spark.executor.cores", "2")
    .getOrCreate()
)

print("Connecte au cluster :", spark.sparkContext.master)
print("Version Spark :", spark.version)


# -----------------------------------------------------------------------
# ETAPE 2 - Ingestion : lecture du CSV directement depuis l'URL publique
# -----------------------------------------------------------------------
# Dataset JHU CSSE : cas confirmes de COVID-19 par pays/region, format "wide"
# (une colonne par date). Source maintenue par l'universite Johns Hopkins.
url = (
    "https://raw.githubusercontent.com/CSSEGISandData/COVID-19/master/"
    "csse_covid_19_data/csse_covid_19_time_series/"
    "time_series_covid19_confirmed_global.csv"
)

# Spark ne sait pas lire une URL HTTP directement : on telecharge d'abord
# avec pandas (plus simple pour un seul petit fichier), puis on convertit
# en DataFrame Spark. En production, on utiliserait plutot un connecteur
# direct (S3, MinIO, HDFS) -- ce qu'on fera la semaine prochaine avec MinIO.
import pandas as pd

pdf = pd.read_csv(url)
df_wide = spark.createDataFrame(pdf)

print(f"\nLignes : {df_wide.count()}")
print(f"Colonnes : {len(df_wide.columns)}")
df_wide.select(df_wide.columns[:6]).show(5)


# -----------------------------------------------------------------------
# ETAPE 3 - Transformation : format wide -> format long
# -----------------------------------------------------------------------
# Le CSV original a une colonne par date (1/22/20, 1/23/20, ...), ce qui
# n'est pas exploitable pour de l'analyse. On le transforme en format long :
# une ligne = (pays, date, nombre de cas). C'est une transformation
# classique en data engineering, et un bon exercice de manipulation Spark.

id_cols = ["Province/State", "Country/Region", "Lat", "Long"]
date_cols = [c for c in df_wide.columns if c not in id_cols]

# stack() construit dynamiquement l'expression SQL de "depivotage"
stack_expr = ", ".join([f"'{d}', `{d}`" for d in date_cols])
n = len(date_cols)

df_long = df_wide.select(
    F.col("Country/Region").alias("pays"),
    F.col("Province/State").alias("province"),
    F.expr(f"stack({n}, {stack_expr}) as (date_str, cas_confirmes)")
)

# Conversion de la date texte ("1/22/20") en vraie date Spark
df_long = df_long.withColumn(
    "date", F.to_date(F.col("date_str"), "M/d/yy")
).drop("date_str")

print(f"\nLignes apres transformation wide->long : {df_long.count():,}")
df_long.show(5)


# -----------------------------------------------------------------------
# ETAPE 4 - Agregation : total quotidien par pays
# -----------------------------------------------------------------------
# Certains pays ont plusieurs lignes (decoupage par province/etat), on
# agrege pour avoir un total nationale par jour.
df_daily = (
    df_long
    .groupBy("pays", "date")
    .agg(F.sum("cas_confirmes").alias("total_cas"))
    .orderBy("pays", "date")
)

print("\nExemple agrege (Cote d'Ivoire) :")
df_daily.filter(F.col("pays") == "Cote d'Ivoire").show(10)


# -----------------------------------------------------------------------
# ETAPE 5 - Observer le partitionnement AVANT toute action explicite
# -----------------------------------------------------------------------
# C'est le coeur de l'exercice : voir comment Spark distribue les donnees
# par defaut, sans rien lui demander explicitement.
print(f"\nNombre de partitions (par defaut) : {df_daily.rdd.getNumPartitions()}")

# Repartition explicite par pays : chaque pays se retrouve dans une seule
# partition, ce qui est utile si on veut ensuite traiter ou ecrire les
# donnees pays par pays (comme le ferait une vraie pipeline de production).
df_repartitioned = df_daily.repartition("pays")
print(f"Nombre de partitions (apres repartition par pays) : {df_repartitioned.rdd.getNumPartitions()}")


# -----------------------------------------------------------------------
# ETAPE 6 - Ecriture partitionnee sur disque (simulation du stockage distribue)
# -----------------------------------------------------------------------
# partitionBy("pays") cree un sous-dossier par pays, exactement comme le
# ferait Spark en ecrivant sur HDFS ou S3/MinIO en production. C'est la
# meme logique de partitionnement physique qu'on retrouvera avec MinIO.
output_path = "/opt/spark-data/covid_partitionne"

(
    df_daily
    .filter(F.col("date") >= "2023-01-01")   # sous-ensemble pour rester leger
    .write
    .mode("overwrite")
    .partitionBy("pays")
    .parquet(output_path)
)

print(f"\nDonnees ecrites dans {output_path}")
print("Va voir dans le dossier ./data/covid_partitionne sur ton PC :")
print("un sous-dossier par pays a ete cree automatiquement (ex: pays=France/)")


# -----------------------------------------------------------------------
# ETAPE 7 - Verification : relire les donnees partitionnees
# -----------------------------------------------------------------------
df_reread = spark.read.parquet(output_path)
print(f"\nRelecture : {df_reread.count():,} lignes, "
      f"{df_reread.rdd.getNumPartitions()} partitions Spark")

# Spark peut filtrer uniquement le sous-dossier pertinent grace au
# partitionnement (partition pruning) -- gain de performance reel.
print("\nFiltre sur un seul pays (lecture optimisee grace au partitionnement) :")
df_reread.filter(F.col("pays") == "France").show(5)


# -----------------------------------------------------------------------
# Pendant l'execution, va voir http://localhost:4040 pour observer
# les stages et tasks reparties sur le worker.
# -----------------------------------------------------------------------

spark.stop()
print("\nTermine. Cluster deconnecte.")