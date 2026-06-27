"""
Test rapide de connexion au cluster Spark local.
A executer depuis Jupyter (http://localhost:8888) une fois les conteneurs lances.
"""

from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("test-cluster-local")
    .master("spark://spark-master:7077")
    .config("spark.executor.memory", "2g")
    .config("spark.executor.cores", "2")
    .getOrCreate()
)

print("Version Spark :", spark.version)
print("Master :", spark.sparkContext.master)

# petit DataFrame de test pour verifier que le worker execute bien le job
data = [("Abidjan", 1), ("Bouake", 2), ("Yamoussoukro", 3)]
df = spark.createDataFrame(data, ["ville", "id"])
df.show()

print("Nombre de partitions :", df.rdd.getNumPartitions())
print("Si tu vois ce message et le tableau ci-dessus, le cluster fonctionne.")

spark.stop()
