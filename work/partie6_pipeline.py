"""
Partie 6 : Pipeline de production Spark-Kafka (version script)

Lancer (le producteur doit tourner dans un autre terminal) :
  docker exec -it -e PYTHONPATH=/usr/local/spark/python:/usr/local/spark/python/lib/py4j-0.10.9.7-src.zip \
      jupyter python -u /home/jovyan/work/partie6_pipeline.py

Etapes :
  1. Nettoyage : dropDuplicates sur (order_id, status) combine au watermark de 10 minutes
  2. Enrichissement : jointure stream-static avec le referentiel restaurants + distance_band
  3. Sink Silver : Parquet dans lake/silver/orders_clean/, partitionne par city et date
  4. Fenetres : tumbling 10 min (commandes, CA), sliding 10 min / 5 min (taux d'annulation),
     session_window par livreur (inactivite 5 min)
  5. Sink Gold : KPI tumbling en Delta Lake (lake/gold/kpi_city_10min/) + DESCRIBE HISTORY
  6. Reprise apres arret : offsets du checkpoint, comptage avant / apres, sans perte ni doublon
"""
import json
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType,
                               IntegerType, TimestampType)

LAKE = "s3a://lake"
SILVER = f"{LAKE}/silver/orders_clean"
GOLD = f"{LAKE}/gold/kpi_city_10min"
CKPT_SILVER = f"{LAKE}/checkpoints/silver_orders_clean"
CKPT_GOLD = f"{LAKE}/checkpoints/gold_kpi_city_10min"


def titre(texte):
    print("\n" + "=" * 78 + "\n" + texte + "\n" + "=" * 78, flush=True)


spark = (SparkSession.builder
         .appName("FastFood-Partie6-Pipeline")
         .master("spark://spark-master:7077")
         .config("spark.driver.host", "jupyter")
         .config("spark.driver.bindAddress", "0.0.0.0")
         .config("spark.executor.memory", "768m")
         .config("spark.sql.shuffle.partitions", "4")
         # Kafka + S3 : bibliotheques locales (work/jars) ; Delta Lake : petit package telecharge
         .config("spark.driver.extraClassPath", "/home/jovyan/work/jars/*")
         .config("spark.executor.extraClassPath", "/home/jovyan/work/jars/*")
         .config("spark.jars.packages", "io.delta:delta-spark_2.12:3.2.0")
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         # suppression des doublons puis agregation fenetree : deux operateurs avec etat enchaines
         .config("spark.sql.streaming.statefulOperator.checkCorrectness.enabled", "false")
         .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
         .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
titre(f"SparkSession OK - Spark {spark.version} - Delta Lake active")

# ---------------------------------------------------------------------------
# Source Kafka
# ---------------------------------------------------------------------------
orders_schema = StructType([
    StructField("order_id",      StringType()),
    StructField("restaurant_id", StringType()),
    StructField("customer_id",   StringType()),
    StructField("city",          StringType()),
    StructField("status",        StringType()),
    StructField("amount_mad",    DoubleType()),
    StructField("items_count",   IntegerType()),
    StructField("distance_km",   DoubleType()),
    StructField("courier_id",    StringType()),
    StructField("event_time",    TimestampType()),
])


def lire_kafka():
    raw = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", "kafka:9092")
           .option("subscribe", "orders")
           .option("startingOffsets", "latest")
           .load())
    return (raw.select(F.from_json(F.col("value").cast("string"), orders_schema,
                                   {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ssX"}).alias("o"))
               .select("o.*"))


# 1. Nettoyage : watermark + dedoublonnage sur (order_id, status)
def nettoyer(df):
    return (df.withWatermark("event_time", "10 minutes")
              .dropDuplicatesWithinWatermark(["order_id", "status"]))


# 2. Enrichissement : jointure stream-static + distance_band + date
restaurants = (spark.read.json(f"{LAKE}/bronze/referentiel/restaurants.json")
               .select("restaurant_id", F.col("name").alias("restaurant_name"), "category")
               .cache())
print("Referentiel restaurants (statique) :", restaurants.count(), "lignes")


def enrichir(df):
    return (df.join(restaurants, "restaurant_id", "left")
              .withColumn("distance_band",
                          F.when(F.col("distance_km") < 2, "court")
                           .when(F.col("distance_km") <= 5, "moyen")
                           .otherwise("long"))
              .withColumn("date", F.to_date("event_time")))


# ---------------------------------------------------------------------------
# 3. Sink Silver (Parquet partitionne par city et date)
# ---------------------------------------------------------------------------
def demarrer_silver():
    return (enrichir(nettoyer(lire_kafka()))
            .writeStream
            .format("parquet")
            .option("path", SILVER)
            .option("checkpointLocation", CKPT_SILVER)
            .partitionBy("city", "date")
            .outputMode("append")
            .trigger(processingTime="30 seconds")
            .queryName("silver_orders_clean")
            .start())


q_silver = demarrer_silver()
titre("ETAPE 3 : sink Silver demarre -> lake/silver/orders_clean/ (partitionBy city, date)")

# ---------------------------------------------------------------------------
# 5. Sink Gold : KPI de la fenetre tumbling 10 min en Delta Lake (upsert idempotent)
# ---------------------------------------------------------------------------
spark.sql(f"""
    CREATE TABLE IF NOT EXISTS delta.`{GOLD}` (
        city STRING, window_start TIMESTAMP, window_end TIMESTAMP,
        nb_commandes BIGINT, ca_mad DOUBLE, nb_evenements BIGINT)
    USING DELTA""")

kpi_tumbling = (nettoyer(lire_kafka())
                .groupBy(F.window("event_time", "10 minutes"), "city")
                .agg(F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("nb_commandes"),
                     F.round(F.sum(F.when(F.col("status") == "DELIVERED", F.col("amount_mad"))
                                   .otherwise(0.0)), 2).alias("ca_mad"),
                     F.count("*").alias("nb_evenements"))
                .select("city",
                        F.col("window.start").alias("window_start"),
                        F.col("window.end").alias("window_end"),
                        "nb_commandes", "ca_mad", "nb_evenements"))


def upsert_gold(batch_df, batch_id):
    """MERGE dans la table Delta : rejouer un meme batch donne le meme resultat (idempotent)."""
    if batch_df.isEmpty():
        return
    batch_df.createOrReplaceTempView("gold_updates")
    batch_df.sparkSession.sql(f"""
        MERGE INTO delta.`{GOLD}` t
        USING gold_updates s
        ON t.city = s.city AND t.window_start = s.window_start
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")


q_gold = (kpi_tumbling.writeStream
          .foreachBatch(upsert_gold)
          .option("checkpointLocation", CKPT_GOLD)
          .outputMode("update")
          .trigger(processingTime="30 seconds")
          .queryName("gold_kpi_city_10min")
          .start())
titre("ETAPE 5 : sink Gold demarre -> lake/gold/kpi_city_10min/ (Delta Lake, MERGE par batch)")

time.sleep(45)

# ---------------------------------------------------------------------------
# 4. Fenetres : tumbling, sliding, session
# ---------------------------------------------------------------------------
titre("ETAPE 4a : fenetre TUMBLING 10 min par ville (nombre de commandes et CA)")
q_tumb = (kpi_tumbling.writeStream.format("console").outputMode("update")
          .option("truncate", False).option("numRows", 12)
          .trigger(processingTime="20 seconds").queryName("console_tumbling").start())
time.sleep(50)
q_tumb.stop()

titre("ETAPE 4b : fenetre SLIDING 10 min glissant toutes les 5 min (taux d'annulation par ville)")
sliding = (nettoyer(lire_kafka())
           .groupBy(F.window("event_time", "10 minutes", "5 minutes"), "city")
           .agg(F.sum(F.when(F.col("status") == "CREATED", 1).otherwise(0)).alias("crees"),
                F.sum(F.when(F.col("status") == "CANCELLED", 1).otherwise(0)).alias("annulees"))
           .withColumn("taux_annulation_pct",
                       F.round(100 * F.col("annulees") / F.col("crees"), 2))
           .select(F.col("window.start").alias("debut"), F.col("window.end").alias("fin"),
                   "city", "crees", "annulees", "taux_annulation_pct"))
q_slide = (sliding.writeStream.format("console").outputMode("update")
           .option("truncate", False).option("numRows", 12)
           .trigger(processingTime="20 seconds").queryName("console_sliding").start())
time.sleep(50)
q_slide.stop()

titre("ETAPE 4c : fenetre SESSION par livreur (inactivite 5 min) : duree de la session de travail")
sessions = (nettoyer(lire_kafka())
            .groupBy(F.session_window("event_time", "5 minutes"), "courier_id")
            .agg(F.count("*").alias("nb_evenements"))
            .select("courier_id",
                    F.col("session_window.start").alias("debut_session"),
                    F.col("session_window.end").alias("fin_session"),
                    F.round((F.col("session_window.end").cast("long")
                             - F.col("session_window.start").cast("long")) / 60, 1).alias("duree_min"),
                    "nb_evenements")
            .orderBy(F.desc("duree_min")))
q_sess = (sessions.writeStream.format("console").outputMode("complete")
          .option("truncate", False).option("numRows", 10)
          .trigger(processingTime="20 seconds").queryName("console_sessions").start())
time.sleep(50)
q_sess.stop()

# ---------------------------------------------------------------------------
# 5 (suite). Lecture batch de la table Gold + DESCRIBE HISTORY
# ---------------------------------------------------------------------------
titre("ETAPE 5 : lecture batch de la table Delta Gold")
spark.read.format("delta").load(GOLD).orderBy(F.desc("window_start"), "city").show(12, truncate=False)

titre("ETAPE 5 : DESCRIBE HISTORY sur la table Delta Gold")
(spark.sql(f"DESCRIBE HISTORY delta.`{GOLD}`")
      .select("version", "timestamp", "operation", "operationMetrics.numTargetRowsInserted",
              "operationMetrics.numTargetRowsUpdated")
      .show(12, truncate=False))

# ---------------------------------------------------------------------------
# 6. Reprise apres arret (offsets, checkpoint, sans perte ni doublon)
# ---------------------------------------------------------------------------
def as_obj(x):
    return json.loads(x) if isinstance(x, str) else x


def compter_silver():
    df = spark.read.parquet(SILVER)
    return df.count(), df.select("order_id", "status").distinct().count()


titre("ETAPE 6 : avant l'arret de la requete Silver")
dernier = q_silver.lastProgress
offsets_avant = dernier["sources"][0]["endOffset"]
batch_avant = dernier["batchId"]
q_silver.stop()
total_avant, distincts_avant = compter_silver()
print("Dernier batch traite          :", batch_avant)
print("Offsets Kafka atteints (fin)   :", offsets_avant)
print(f"Lignes Silver avant l'arret    : {total_avant}  (couples order_id/status distincts : {distincts_avant})")
print("\n>>> La requete Silver est ARRETEE pendant 2 minutes ; le producteur continue d'envoyer.")
print(">>> MAINTENANT, dans un autre terminal, lance :")
print("    docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --describe --all-groups")
print("    docker exec minio mc ls local/lake/checkpoints/silver_orders_clean/offsets/", flush=True)
time.sleep(120)

titre("ETAPE 6 : redemarrage de la requete Silver avec le MEME checkpoint")
q_silver = demarrer_silver()
attente = 0
while attente < 180 and not any(p["numInputRows"] > 0 for p in q_silver.recentProgress):
    time.sleep(5)
    attente += 5
premier = next((p for p in q_silver.recentProgress if p["numInputRows"] > 0), q_silver.lastProgress)
print("Premier batch apres redemarrage :", premier["batchId"])
print("Offsets de depart (startOffset)  :", premier["sources"][0]["startOffset"])
print("Evenements lus dans ce batch     :", premier["numInputRows"], "(produits pendant l'arret)")
print("startOffset == offsets avant l'arret ?",
      as_obj(premier["sources"][0]["startOffset"]) == as_obj(offsets_avant))

print("\nContenu du fichier d'offsets du checkpoint (batch", premier["batchId"], ") :")
spark.read.text(f"{CKPT_SILVER}/offsets/{premier['batchId']}").show(truncate=False)

time.sleep(40)
total_apres, distincts_apres = compter_silver()
print(f"Lignes Silver apres redemarrage : {total_apres}  (couples order_id/status distincts : {distincts_apres})")
print(f"Nouvelles lignes ajoutees       : {total_apres - total_avant}")
print(f"Doublons dans la couche Silver  : {total_apres - distincts_apres}  (0 = aucun doublon)")

titre("ETAPE 5 : DESCRIBE HISTORY final de la table Gold")
(spark.sql(f"DESCRIBE HISTORY delta.`{GOLD}`")
      .select("version", "timestamp", "operation").show(20, truncate=False))

titre("Arret des requetes")
for q in spark.streams.active:
    print("Arret de", q.name)
    q.stop()
spark.stop()
titre("Partie 6 terminee - verifier ensuite : docker exec minio mc ls --recursive local/lake/")