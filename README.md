# Cluster Spark local avec Docker

## Architecture

- **spark-master** : coordonne le cluster (UI sur http://localhost:8080)
- **spark-worker** : exécute les tâches (1 worker, 2 cores, 3 GB RAM, UI sur http://localhost:8081)
- **jupyter** : notebook avec PySpark préinstallé (http://localhost:8888)

Budget RAM total : ~7.5 GB sur tes 12 GB disponibles (laisse de la marge pour le système).

## Lancer le cluster

```bash
cd spark-local
docker-compose up -d
```

Attends ~30 secondes que tout démarre, puis vérifie :

```bash
docker-compose ps
docker stats --no-stream
```

## Vérifier que ça fonctionne

1. Ouvre http://localhost:8080 → tu dois voir le master avec 1 worker connecté ("Workers: 1, Alive")
2. Ouvre http://localhost:8888 → copie le token affiché dans les logs (`docker logs spark-jupyter`)
3. Dans Jupyter, ouvre un notebook et copie-colle le contenu de `notebooks/test_cluster.py`
4. Exécute. Si tu vois le tableau avec Abidjan/Bouaké/Yamoussoukro, ton cluster fonctionne.

## Pendant l'exécution d'un job

Ouvre http://localhost:4040 pour voir le détail du job en cours (stages, tasks, temps d'exécution).
C'est l'interface que tu utiliseras le plus souvent pour debugger les performances.

## Arrêter le cluster

```bash
docker-compose down
```

Pour tout supprimer y compris les volumes :

```bash
docker-compose down -v
```

## Dépannage RAM (12 GB)

Si Docker rame ou que les conteneurs crashent (`OOMKilled` dans `docker logs`) :

- Vérifie l'allocation RAM de Docker Desktop (Settings > Resources) — donne-lui au moins 8 GB
- Réduis `SPARK_WORKER_MEMORY` à `2G` dans le docker-compose.yml
- Lance seulement master + worker sans Jupyter si tu codes en local avec `spark-submit`

## Ports résumé

| Port | Service |
|------|---------|
| 8080 | Spark master UI |
| 8081 | Spark worker UI |
| 7077 | communication interne master/worker |
| 8888 | Jupyter Lab |
| 4040 | UI du job Spark en cours d'exécution |
