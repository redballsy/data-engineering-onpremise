# Image dédiée pour le notebook Jupyter, construite sur la même base
# que spark-master et spark-worker afin de garantir une compatibilité
# binaire totale (même version de PySpark des deux côtés).
FROM apache/spark:3.5.6

# Etape d'installation : necessite temporairement les droits root
# pour ecrire dans les dossiers systeme de Python (site-packages).
USER root

RUN pip install --no-cache-dir jupyterlab pandas pyarrow kafka-python pymongo

# L'image officielle apache/spark fournit pyspark sous forme de fichiers
# .zip dans $SPARK_HOME/python/lib (pas via pip). spark-submit ajoute ce
# chemin automatiquement, mais un process Jupyter lance par lui-meme ne
# le connait pas : on doit donc l'ajouter explicitement a PYTHONPATH.
# Le zip py4j contient un numero de version dans son nom (py4j-X.Y.Z.zip) :
# plutot que de coder cette version en dur (fragile si l'image evolue),
# on cree un lien symbolique a nom fixe vers le zip, quel qu'il soit.
RUN ln -s $(ls ${SPARK_HOME}/python/lib/py4j-*.zip) ${SPARK_HOME}/python/lib/py4j.zip
ENV PYTHONPATH="${SPARK_HOME}/python:${SPARK_HOME}/python/lib/py4j.zip"

# L'image officielle apache/spark definit deja un utilisateur non-root
# avec l'UID 185, mais son repertoire home (/home/spark) appartient a
# root par defaut : Jupyter a besoin d'y ecrire des fichiers de config
# et de runtime (~/.local/share/jupyter/...), donc on cree ce dossier
# et on lui en donne explicitement la propriete avant de basculer dessus.
RUN mkdir -p /home/spark /tmp/jupyter-checkpoints && chown -R 185:185 /home/spark /tmp/jupyter-checkpoints
ENV HOME=/home/spark

# On bascule sur l'utilisateur non-root pour l'execution : aucune
# installation ne se fera plus en root une fois le conteneur demarre.
USER 185

# Ce dossier sera ecrase par le volume "./notebooks" monte depuis
# docker-compose.yml (c'est voulu : ca permet de retrouver tes notebooks
# sur ton PC). Les checkpoints Jupyter sont redirigés vers /tmp pour éviter
# les erreurs de permission sur les volumes montés depuis Windows.
WORKDIR /opt/spark-apps

EXPOSE 8888 4040

CMD ["jupyter", "lab", \
     "--ip=0.0.0.0", \
     "--port=8888", \
     "--no-browser", \
     "--notebook-dir=/opt/spark-apps", \
     "--ServerApp.token=spark123", \
     "--FileCheckpoints.checkpoint_dir=/tmp/jupyter-checkpoints"]