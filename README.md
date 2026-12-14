# crunch — 4 jobs sur les pages vues de Wikipédia FR

TP1 HADOOP (IPSSI). Job PySpark (API RDD) soumis à un cluster Spark local
(Docker), qui lit les pages vues horaires de Wikipédia FR et répond à 4 questions.

## Données

Source : [pageviews Wikimedia](https://dumps.wikimedia.org/other/pageviews/), un
fichier gzip par heure. Jour étudié : **1er novembre 2026** (24 fichiers, ~1 Go).

Les données ne sont **pas** versionnées (voir `.gitignore`). Les récupérer avec :

```bash
python telecharger.py 20261101
```

Elles sont écrites dans `data/pageviews/20261101/`.

## Cluster Spark (Docker)

```bash
docker compose up -d      # démarrer
docker compose down       # arrêter
```

| Interface | URL |
|---|---|
| Spark master | http://localhost:8080 |
| Spark UI (application en cours) | http://localhost:4040 |
| Spark History (terminées) | http://localhost:18080 |

`./jobs` est monté dans `/work/jobs`, `./data` dans `/work/data`. Le mode
`local[*]` est interdit : le job est soumis au master.

## Soumettre le job

```bash
docker exec crunch-spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /work/jobs/pages_fr.py 20261101
```

## Les 4 jobs (`jobs/pages_fr.py`)

On ne garde que les projets `fr` et `fr.m`, sans la page `-` ni les titres
contenant `:`.

- **Q1** — Nombre de pages distinctes vues sur les 24 h.
- **Q2** — Nombre total de vues sur ces pages.
- **Q3** — Les 10 articles les plus vus (desktop + mobile, toutes heures).
- **Q4** — Articles regroupés par nombre de mots du titre (séparés par `_`) ;
  total des vues par groupe.
