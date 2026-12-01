"""
Partie 5 : Structured Streaming depuis Kafka (version script)

Lancer (le producteur doit tourner dans un autre terminal) :
  docker exec -it jupyter python -u /home/jovyan/work/partie5_streaming.py

Le script :
  1. lit le topic Kafka "orders" et convertit value en colonnes typees (from_json)
  2. ecrit le flux brut (JSON) dans lake/bronze/orders_raw/ (checkpoint dedie)
  3. compte les commandes par ville et par statut (console, outputMode complete)
  4. ajoute un watermark de 10 minutes et montre les evenements trop en retard ignores
  5. arrete proprement toutes les requetes
"""
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType,
                               IntegerType, TimestampType)


def titre(texte):
    print("\n" + "=" * 70 + "\n" + texte + "\n" + "=" * 70, flush=True)


spark = (SparkSession.builder
         .appName("FastFood-Partie5-Streaming")
         .master("spark://spark-master:7077")
         .config("spark.driver.host", "jupyter")
         .config("spark.driver.bindAddress", "0.0.0.0")
         .config("spark.executor.memory", "768m")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.driver.extraClassPath", "/home/jovyan/work/jars/*")
         .config("spark.executor.extraClassPath", "/home/jovyan/work/jars/*")
         .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000")
         .config("spark.hadoop.fs.s3a.access.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.secret.key", "minioadmin")
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
titre(f"SparkSession OK - Spark {spark.version} - {spark.sparkContext.master}")

# ---------------------------------------------------------------------------
# 1. Source Kafka + from_json
# ---------------------------------------------------------------------------
raw = (spark.readStream
       .format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "orders")
       .option("startingOffsets", "latest")
       .load())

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

orders = (raw.select(F.from_json(F.col("value").cast("string"), orders_schema,
                                 {"timestampFormat": "yyyy-MM-dd'T'HH:mm:ssX"}).alias("o"))
             .select("o.*"))

# ---------------------------------------------------------------------------
# 2. Couche Bronze : flux brut (JSON) avec checkpoint dedie
# ---------------------------------------------------------------------------
q_bronze = (raw.selectExpr("CAST(value AS STRING) AS value")
            .writeStream
            .format("text")
            .option("path", "s3a://lake/bronze/orders_raw/")
            .option("checkpointLocation", "s3a://lake/checkpoints/bronze_orders_raw/")
            .trigger(processingTime="30 seconds")
            .queryName("bronze_orders_raw")
            .start())
titre("Requete Bronze demarree (lake/bronze/orders_raw/)")

# ---------------------------------------------------------------------------
# 3. Nombre de commandes par ville et par statut (console, complete)
# ---------------------------------------------------------------------------
titre("ETAPE 5 : nombre de commandes par ville et par statut (outputMode complete)")
q_complete = (orders.groupBy("city", "status").count()
              .orderBy("city", "status")
              .writeStream
              .format("console")
              .outputMode("complete")
              .option("truncate", False)
              .option("numRows", 20)
              .trigger(processingTime="20 seconds")
              .queryName("console_ville_statut")
              .start())
time.sleep(70)          # ~3 micro-batches : les compteurs augmentent a chaque batch
q_complete.stop()

# ---------------------------------------------------------------------------
# 4. Watermark de 10 minutes sur event_time
# ---------------------------------------------------------------------------
titre("ETAPE 6 : watermark de 10 minutes (fenetres de 5 minutes par ville, outputMode update)")
q_wm = (orders
        .withWatermark("event_time", "10 minutes")
        .groupBy(F.window("event_time", "5 minutes"), "city")
        .count()
        .writeStream
        .format("console")
        .outputMode("update")
        .option("truncate", False)
        .option("numRows", 8)
        .trigger(processingTime="20 seconds")
        .queryName("fenetres_watermark")
        .start())
time.sleep(100)

titre("ETAPE 6 : metriques du watermark (extrait des logs de progression)")
total_ignores = 0
for p in q_wm.recentProgress:
    ignores = sum(op.get("numRowsDroppedByWatermark", 0) for op in p.get("stateOperators", []))
    total_ignores += ignores
    et = p.get("eventTime", {})
    print(f"batch {p['batchId']:>3} | lignes lues {p['numInputRows']:>5} | "
          f"event_time min {et.get('min', '-'):<24} | max {et.get('max', '-'):<24} | "
          f"watermark {et.get('watermark', '-'):<24} | ignorees {ignores}")
print(f"\nTOTAL des evenements trop en retard ignores par le watermark : {total_ignores}")
print("Un evenement est ignore si son event_time < (event_time max deja vu - 10 minutes).")

# ---------------------------------------------------------------------------
# 5. Arret propre
# ---------------------------------------------------------------------------
titre("Arret des requetes")
for q in spark.streams.active:
    print("Arret de", q.name)
    q.stop()
spark.stop()
titre("Partie 5 terminee")