"""Application Spark unique qui demarre les 5 requetes de streaming (economise la RAM).

  spark-submit ... streaming/app.py                  -> toutes les requetes
  spark-submit ... streaming/app.py --only bronze    -> une seule (ou 'bronze,montant')
Chaque requete a SON checkpoint : ne jamais les supprimer ni les partager.
"""
import sys
from pyspark.sql import functions as F
from pyspark.sql.streaming.state import GroupStateTimeout
from commun import (BOOTSTRAP, CHK, SCHEMA_ALERTE, SCHEMA_TX, creer_tables, get_spark, t)
import regles
import sinks


def lire(spark, topic, schema):
    brut = (spark.readStream.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", topic).option("startingOffsets", "earliest")
            .option("failOnDataLoss", "false").load())
    return brut.select(F.from_json(F.col("value").cast("string"), schema).alias("j")).select("j.*")


def q_bronze(spark):
    return (lire(spark, "transactions", SCHEMA_TX).writeStream.queryName("bronze")
            .foreachBatch(sinks.vers_bronze).option("checkpointLocation", f"{CHK}/bronze")
            .trigger(processingTime="10 seconds").start())


def q_bronze_alertes(spark):
    return (lire(spark, "alertes", SCHEMA_ALERTE).writeStream.queryName("bronze_alertes")
            .foreachBatch(sinks.vers_bronze_alertes).option("checkpointLocation", f"{CHK}/bronze_alertes")
            .trigger(processingTime="10 seconds").start())


def q_cassandra(spark):
    return (lire(spark, "transactions", SCHEMA_TX).writeStream.queryName("cassandra")
            .foreachBatch(sinks.vers_cassandra).option("checkpointLocation", f"{CHK}/cassandra")
            .trigger(processingTime="2 seconds").start())


def q_montant(spark):
    def traiter(lot, batch_id):
        s = lot.sparkSession
        s.sql(f"REFRESH TABLE {t('gold.moyenne_carte')}")      # relit la table mise a jour par le batch
        alertes = regles.alertes_montant(lot, s.table(t("gold.moyenne_carte"))).union(regles.alertes_commercant(lot))
        sinks.ecrire_alertes_kafka(alertes)
    return (lire(spark, "transactions", SCHEMA_TX).writeStream.queryName("montant")
            .foreachBatch(traiter).option("checkpointLocation", f"{CHK}/montant")
            .trigger(processingTime="2 seconds").start())


def q_rafale(spark):
    tx = lire(spark, "transactions", SCHEMA_TX).select("tx_id", "carte_id", "ts") \
        .withWatermark("ts", f"{regles.RETARD} seconds")
    alertes = tx.groupBy("carte_id").applyInPandasWithState(
        regles.rafale, regles.RAFALE_SORTIE, regles.RAFALE_ETAT, "append",
        GroupStateTimeout.EventTimeTimeout)
    sortie = alertes.select(F.col("tx_id").alias("key"),
                            F.to_json(F.struct("tx_id", "regle", "score", "ts")).alias("value"))
    return (sortie.writeStream.queryName("rafale").format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP).option("topic", "alertes")
            .option("checkpointLocation", f"{CHK}/rafale").outputMode("append")
            .trigger(processingTime="2 seconds").start())


def q_voyage(spark):
    tx = lire(spark, "transactions", SCHEMA_TX).select("tx_id", "carte_id", "ts", "lat", "lon") \
        .withWatermark("ts", f"{regles.RETARD} seconds")
    alertes = tx.groupBy("carte_id").applyInPandasWithState(
        regles.voyage, regles.RAFALE_SORTIE, regles.VOYAGE_ETAT, "append",
        GroupStateTimeout.EventTimeTimeout)
    sortie = alertes.select(F.col("tx_id").alias("key"),
                            F.to_json(F.struct("tx_id", "regle", "score", "ts")).alias("value"))
    return (sortie.writeStream.queryName("voyage").format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP).option("topic", "alertes")
            .option("checkpointLocation", f"{CHK}/voyage").outputMode("append")
            .trigger(processingTime="2 seconds").start())


REQUETES = {"bronze": q_bronze, "bronze_alertes": q_bronze_alertes, "cassandra": q_cassandra,
            "montant": q_montant, "rafale": q_rafale, "voyage": q_voyage}

if __name__ == "__main__":
    choix = (sys.argv[sys.argv.index("--only") + 1].split(",") if "--only" in sys.argv
             else list(REQUETES))
    spark = get_spark("paytanja-streaming")
    creer_tables(spark)
    for nom in choix:
        REQUETES[nom](spark)
        print("requete demarree:", nom, flush=True)
    spark.streams.awaitAnyTermination()
