# Pipeline temps réel avec Spark et Kafka : analyse des commandes FastFood.ma

Projet du module **Écosystème Big Data 2**, 5e année, EMSI Rabat (année universitaire 2026-2027).

**Binôme :** Imane AIT M'HAND et Hajar RAHHOU

FastFood.ma est une plateforme fictive de livraison de repas (Casablanca, Rabat, Marrakech, Tanger).
Le projet traite les commandes avec **Apache Spark** (SparkCore, Spark SQL, GraphFrames, Structured Streaming),
**Apache Kafka** et un Data Lake **MinIO** organisé en couches Bronze, Silver et Gold.

- Jalon 1 : Parties 1 à 4, traitement batch et analyse de graphes
- **Jalon 2** : Parties 5 et 6, streaming depuis Kafka et Delta Lake (à venir)

---

## Architecture

```
producer.py ──> Kafka (topic orders, 3 partitions) ──> Spark ──> MinIO (lake/)
                                                                   ├── bronze/   données brutes (JSON)
                                                                   ├── silver/   données nettoyées (Parquet)
                                                                   └── gold/     indicateurs (Delta Lake, Jalon 2)
```

| Service                                  | Image                                    | Rôle                                                   | Interface                                    |
| ---------------------------------------- | ---------------------------------------- | ------------------------------------------------------- | -------------------------------------------- |
| `kafka`                                | `apache/kafka:3.8.0`                   | Bus de messages (mode KRaft)                            | `localhost:29092`                          |
| `kafka-init`                           | `apache/kafka:3.8.0`                   | Crée le topic `orders` (3 partitions) puis s'arrête | -                                            |
| `minio`                                | `bitnamilegacy/minio`                  | Stockage objet S3, crée le bucket `lake`             | API `localhost:9000`                       |
| `spark-master`                         | `jupyter/pyspark-notebook:spark-3.5.3` | Cluster Manager (standalone)                            | http://localhost:8080                        |
| `spark-worker-1` et `spark-worker-2` | `jupyter/pyspark-notebook:spark-3.5.3` | Workers (2 cœurs, 2 Go chacun)                         | http://localhost:8081, http://localhost:8082 |
| `jupyter`                              | `jupyter/pyspark-notebook:spark-3.5.3` | Notebooks PySpark (driver)                              | http://localhost:8888 (token `bigdata`)    |

Spark UI de l'application en cours : http://localhost:4040

**Choix techniques :**

- Les images officielles `minio/minio` et `minio/mc` ne sont plus disponibles sur Docker Hub : nous utilisons `bitnamilegacy/minio`, qui contient aussi le client `mc`.
- Master, Workers et Jupyter utilisent la même image, pour avoir exactement les mêmes versions de Spark et de Python sur le driver et les executors.

---

## Structure du dépôt

```
fastfood-bigdata/
├── docker-compose.yml        # tout l'environnement
├── README.md
└── work/                     # monté dans Jupyter et dans les workers (/home/jovyan/work)
    ├── producer.py           # générateur de commandes et de restaurants
    ├── partie5_streaming.py  # Jalon 2 : Structured Streaming (console, Bronze, modes, watermark)
    ├── partie6_pipeline.py   # Jalon 2 : Silver, fenêtres, Gold Delta (MERGE), reprise
    ├── partie6_consumer_group.py  # Jalon 2 : offsets Spark recopiés dans un consumer group Kafka
    ├── data/                 # données générées (non versionnées)
    ├── jars/                 # connecteurs Kafka / S3 / Delta copiés localement (non versionnés)
    └── notebooks/
        ├── partie1.ipynb     # cluster et SparkSession
        ├── partie2.ipynb     # SparkCore (RDD)
        ├── partie3.ipynb     # Spark SQL et DataFrames, couche Silver
        └── partie4.ipynb     # GraphFrames
```

---

## Prérequis

- **Docker Desktop** démarré (« Engine running »)
- Au moins **8 Go de RAM** sur la machine (voir la section *Mémoire* plus bas)
- Une connexion Internet au premier lancement (téléchargement des images et des packages Spark)

---

## Lancer le projet

Toutes les commandes se lancent depuis le dossier `fastfood-bigdata` (PowerShell sous Windows).

### 1. Démarrer l'environnement

```powershell
docker compose up -d
docker compose ps
```

Vérifications :

- http://localhost:8080 affiche **Alive Workers: 2**
- `docker compose logs kafka-init` affiche `Topic: orders  PartitionCount: 3`
- le bucket existe :

```powershell
docker exec minio mc alias set local http://localhost:9000 minioadmin minioadmin
docker exec minio mc ls local
```

### 2. Générer les données

```powershell
docker exec -w /home/jovyan/work jupyter python producer.py --mode restaurants
docker exec -w /home/jovyan/work jupyter python producer.py --mode file --n 50000
```

Résultat : `work/data/restaurants.json` (200 restaurants) et `work/data/orders_history.jsonl` (50 000 événements,
environ 5 % d'événements en retard et 2 % de doublons).

### 3. Déposer les données dans la couche Bronze

```powershell
docker cp work\data\orders_history.jsonl minio:/tmp/orders_history.jsonl
docker exec minio mc cp /tmp/orders_history.jsonl local/lake/bronze/history/orders_history.jsonl

docker cp work\data\restaurants.json minio:/tmp/restaurants.json
docker exec minio mc cp /tmp/restaurants.json local/lake/bronze/referentiel/restaurants.json
```

### 4. Exécuter les notebooks

Ouvrir http://localhost:8888 (token `bigdata`), aller dans `work/notebooks/`, puis exécuter les notebooks **dans l'ordre**,
cellule par cellule :

| Notebook          | Contenu                                                                                                     |
| ----------------- | ----------------------------------------------------------------------------------------------------------- |
| `partie1.ipynb` | SparkSession connectée au Master, version, cœurs disponibles                                              |
| `partie2.ipynb` | RDD : CA et panier moyen par ville, top 5 des restaurants, lineage                                          |
| `partie3.ipynb` | Schéma explicite, DataFrame et SQL, jointure, UDF vs `when/otherwise`, Parquet Silver, `explain(True)` |
| `partie4.ipynb` | GraphFrames : degrés, PageRank, composantes connexes, motifs, `aggregateMessages`                        |

Avant d'ouvrir un nouveau notebook, arrêter le kernel du précédent (**Kernel → Shut Down Kernel**) pour libérer
les cœurs du cluster.

Vérifier le contenu du Data Lake :

```powershell
docker exec minio mc ls --recursive local/lake/
```

### 5. Jalon 2 : streaming (Parties 5 et 6)

Les Parties 5 et 6 sont des **scripts PySpark** (une requête de streaming tourne sans fin : un script démarre et
arrête proprement ses requêtes, ce qui rend la démonstration reproductible).

a) Copier une fois les jars des connecteurs dans `work/jars/` (après avoir exécuté au moins une fois les notebooks,
qui les téléchargent dans `~/.ivy2/jars`) :

```powershell
docker exec jupyter bash -c "mkdir -p /home/jovyan/work/jars && cp /home/jovyan/.ivy2/jars/*.jar /home/jovyan/work/jars/ && rm -f /home/jovyan/work/jars/*slf4j*"
```

b) Dans un **premier terminal**, lancer le producteur Kafka (laisser tourner) :

```powershell
docker exec -it jupyter python -u /home/jovyan/work/producer.py --mode kafka --rate 20
```

c) Dans un **second terminal**, lancer la partie voulue :

```powershell
docker exec -it -e PYTHONPATH=/usr/local/spark/python:/usr/local/spark/python/lib/py4j-0.10.9.7-src.zip jupyter python -u /home/jovyan/work/partie5_streaming.py
docker exec -it -e PYTHONPATH=/usr/local/spark/python:/usr/local/spark/python/lib/py4j-0.10.9.7-src.zip jupyter python -u /home/jovyan/work/partie6_pipeline.py
```

| Script                   | Contenu                                                                                                                                                                                                         |
| ------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `partie5_streaming.py` | Lecture Kafka + `from_json`, couche Bronze (JSON), comptage en mode `complete`, fenêtres avec watermark de 10 min en mode `update` et lignes ignorées                                                   |
| `partie6_pipeline.py`  | Déduplication (`dropDuplicatesWithinWatermark`), jointure stream-static, Silver Parquet, fenêtres tumbling / sliding / session, Gold Delta par `MERGE`, `DESCRIBE HISTORY`, test d'arrêt et de reprise |

Pour comparer avec `kafka-consumer-groups.sh` (Spark garde ses offsets dans le checkpoint, pas dans Kafka),
`partie6_consumer_group.py` recopie après chaque micro-batch les offsets traités dans le groupe `fastfood-spark` :

```powershell
docker exec -it -e PYTHONPATH=/usr/local/spark/python:/usr/local/spark/python/lib/py4j-0.10.9.7-src.zip jupyter python -u /home/jovyan/work/partie6_consumer_group.py
# pendant qu'il tourne, dans un autre terminal :
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --group fastfood-spark
```

d) Vérifications utiles pendant la démonstration :

```powershell
docker exec minio mc ls --recursive local/lake/ --summarize
docker exec minio mc cat local/lake/checkpoints/silver_orders_clean/offsets/8
docker exec minio mc ls --recursive local/lake/gold/kpi_city_10min/_delta_log/
```

Arrêter le producteur avec `Ctrl + C` (ou `docker exec jupyter pkill -f producer.py`).

### 6. Arrêter

```powershell
docker compose down        # arrête tout (les données MinIO sont conservées dans le volume)
docker compose down -v     # arrête tout et supprime aussi les données MinIO
```

---

## Mémoire (machines à 8 Go de RAM)

Docker Desktop ne dispose alors que d'environ 3,7 Go. Pour le Jalon 1 :

```powershell
docker compose stop kafka kafka-init       # Kafka n'est pas utilisé dans les Parties 1 à 4
```

Pour le Jalon 2, Kafka est limité à 512 Mo de heap, un seul worker suffit (`docker compose stop spark-worker-2`),
et les scripts utilisent `spark.executor.memory=768m`, `spark.sql.shuffle.partitions=4` et les jars locaux
(`extraClassPath`) pour éviter que les executors téléchargent le jar AWS de 280 Mo.

Pour la Partie 4 (composantes connexes), un seul worker suffit :

```powershell
docker compose stop spark-worker-2
# ... exécuter partie4.ipynb ...
docker compose start spark-worker-2
```

Le notebook de la Partie 4 utilise aussi `localCheckpoint()`, `spark.sql.maxPlanStringLength` et
`connectedComponents(algorithm="graphx")` pour limiter la mémoire du driver.

---

## Principaux résultats (Jalon 1)

- 15 243 commandes livrées après suppression des doublons
- CA par ville : Casablanca 861 635,73 MAD, Rabat 608 437,57, Marrakech 399 662,95, Tanger 319 671,11
- Jointure en `BroadcastHashJoin` ; UDF Python environ 3 fois plus lente que `when/otherwise`
- Graphe : 10 740 sommets, 12 309 arêtes, 4 composantes connexes (une par ville)

## Principaux résultats (Jalon 2)

- Watermark de 10 minutes : 3 événements trop en retard ignorés (`numRowsDroppedByWatermark`)
- Gold (fenêtre 21:40–21:50) : Casablanca 427 commandes / 55 621,39 MAD, Rabat 281 / 41 605,82, Marrakech 210 / 25 249,38, Tanger 177 / 22 697,21
- Taux d'annulation (fenêtre glissante) : Marrakech 17,39 %, Tanger 12,5 %, Casablanca 7,41 %, Rabat 3,51 %
- Table Delta Gold : 14 versions (CREATE TABLE puis 13 `MERGE`)
- Reprise après 2 minutes d'arrêt : redémarrage exactement aux mêmes offsets, 3 088 événements rattrapés, 0 doublon dans Silver
