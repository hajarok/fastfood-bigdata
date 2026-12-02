"""
Partie 6 : suivi de la consommation Kafka dans un consumer group

Spark Structured Streaming garde ses offsets dans son checkpoint et ne les valide pas
dans Kafka : kafka-consumer-groups.sh n'affiche donc rien. Ce script ajoute un
StreamingQueryListener qui, a la fin de chaque micro-batch, recopie les offsets
traites par Spark dans le consumer group "fastfood-spark". On peut alors suivre
la progression et le retard (LAG) avec kafka-consumer-groups.sh --describe.
"""
import json
import time

from kafka import KafkaConsumer, TopicPartition
from kafka.structs import OffsetAndMetadata
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener

GROUPE = "fastfood-spark"
DUREE = 120  # secondes


def titre(texte):
    print("\n" + "=" * 70 + "\n" + texte + "\n" + "=" * 70, flush=True)


def offset_meta(offset):
    # kafka-python < 2.1 : (offset, metadata) ; >= 2.1 : (offset, metadata, leader_epoch)
    try:
        return OffsetAndMetadata(offset, "", -1)
    except TypeError:
        return OffsetAndMetadata(offset, "")


committer = KafkaConsumer(bootstrap_servers="kafka:9092", group_id=GROUPE,
                          enable_auto_commit=False)


class CommitOffsets(StreamingQueryListener):
    def onQueryStarted(self, event):
        pass

    def onQueryProgress(self, event):
        p = event.progress
        for src in p.sources:
            fin = src.endOffset
            if isinstance(fin, str):
                fin = json.loads(fin)
            if not fin:
                continue
            offsets = {TopicPartition(topic, int(part)): offset_meta(int(off))
                       for topic, parts in fin.items() for part, off in parts.items()}
            try:
                committer.commit(offsets)
                print(f"[listener] batch {p.batchId} : offsets valides dans le groupe "
                      f"'{GROUPE}' -> {fin}", flush=True)
            except Exception as e:
                print(f"[listener] commit impossible : {e}", flush=True)

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass


spark = (SparkSession.builder
         .appName("FastFood-Partie6-ConsumerGroup")
         .master("spark://spark-master:7077")
         .config("spark.driver.host", "jupyter")
         .config("spark.driver.bindAddress", "0.0.0.0")
         .config("spark.executor.memory", "768m")
         .config("spark.sql.shuffle.partitions", "4")
         .config("spark.driver.extraClassPath", "/home/jovyan/work/jars/*")
         .config("spark.executor.extraClassPath", "/home/jovyan/work/jars/*")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
spark.streams.addListener(CommitOffsets())
titre(f"SparkSession OK - Spark {spark.version} - groupe Kafka : {GROUPE}")

raw = (spark.readStream
       .format("kafka")
       .option("kafka.bootstrap.servers", "kafka:9092")
       .option("subscribe", "orders")
       .option("startingOffsets", "latest")
       .load())

par_partition = raw.groupBy("partition").agg(F.count("*").alias("messages"),
                                              F.max("offset").alias("dernier_offset"))

q = (par_partition.writeStream
     .queryName("suivi_consumer_group")
     .format("console")
     .outputMode("complete")
     .option("truncate", "false")
     .trigger(processingTime="15 seconds")
     .start())

titre(f"Requete demarree pour {DUREE} s. PENDANT ce temps, dans un autre terminal :\n"
      f"  docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh "
      f"--bootstrap-server kafka:9092 --describe --group {GROUPE}")
time.sleep(DUREE)

q.stop()
committer.close()
titre("Requete arretee. Les offsets restent visibles dans le groupe :\n"
      f"  docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh "
      f"--bootstrap-server kafka:9092 --describe --group {GROUPE}")
spark.stop()