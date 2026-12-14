"""Ecritures : Kafka (alertes), Iceberg Bronze (MERGE), Cassandra."""
import os
from pyspark.sql import functions as F
from commun import BOOTSTRAP, t

CASSANDRA = os.getenv("CASSANDRA", "cassandra-1")


def ecrire_alertes_kafka(df, bootstrap=BOOTSTRAP):
    (df.select(F.col("tx_id").alias("key"),
               F.to_json(F.struct("tx_id", "regle", "score", "ts")).alias("value"))
       .write.format("kafka").option("kafka.bootstrap.servers", bootstrap)
       .option("topic", "alertes").save())


def vers_bronze(lot, batch_id):
    """MERGE sur tx_id : une transaction deja presente n'est pas reinseree."""
    lot.dropDuplicates(["tx_id"]).createOrReplaceTempView("lot_tx")   # doublons DANS le lot
    lot.sparkSession.sql(f"""MERGE INTO {t('bronze.transactions')} b USING lot_tx s
        ON b.tx_id = s.tx_id WHEN NOT MATCHED THEN INSERT *""")


def vers_bronze_alertes(lot, batch_id):
    lot.dropDuplicates(["tx_id", "regle"]).createOrReplaceTempView("lot_al")
    lot.sparkSession.sql(f"""MERGE INTO {t('bronze.alertes')} b USING lot_al s
        ON b.tx_id = s.tx_id AND b.regle = s.regle WHEN NOT MATCHED THEN INSERT *""")


def _ecrire_partition(lignes):
    from cassandra import ConsistencyLevel
    from cassandra.cluster import Cluster
    cluster = Cluster([CASSANDRA])
    session = cluster.connect("paytanja")
    req = session.prepare("INSERT INTO transactions_par_carte "
                          "(carte_id, ts, tx_id, montant, ville, commercant_id) VALUES (?,?,?,?,?,?)")
    req.consistency_level = ConsistencyLevel.LOCAL_QUORUM   # = ONE avec RF=1 sur votre portable
    for r in lignes:
        session.execute(req, (r.carte_id, r.ts, r.tx_id, r.montant, r.ville, r.commercant_id))
    cluster.shutdown()


def vers_cassandra(lot, batch_id):
    """Idempotent : rejouer un lot reecrit les memes cles primaires."""
    lot.select("carte_id", "ts", "tx_id", "montant", "ville", "commercant_id") \
       .foreachPartition(_ecrire_partition)
