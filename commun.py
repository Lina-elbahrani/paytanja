"""Configuration et tables partagees par le streaming et le batch."""
import os
from pyspark.sql import SparkSession

CAT = os.getenv("CAT", "lake")                      # nom du catalogue Iceberg
FMT = os.getenv("FMT", "iceberg")                   # 'parquet' seulement pour les tests locaux
PART = os.getenv("PART", "PARTITIONED BY (days(ts))")
BOOTSTRAP = os.getenv("BOOTSTRAP", "kafka-1:9092")
CHK = os.getenv("CHK", "/data/chk")                 # dossier PERSISTANT des checkpoints
WAREHOUSE = os.getenv("WAREHOUSE", "/data/warehouse")
VILLES = ["Tanger", "Casablanca", "Rabat", "Marrakech", "Fes", "Agadir"]

SCHEMA_TX = ("tx_id string, carte_id string, montant double, ville string, lat double, "
             "lon double, commercant_id string, ts timestamp, fraude_injectee string")
SCHEMA_ALERTE = "tx_id string, regle string, score double, ts timestamp"


def t(nom):
    """Nom complet d'une table : t('bronze.transactions') -> lake.bronze.transactions"""
    return f"{CAT}.{nom}"


def get_spark(nom):
    b = (SparkSession.builder.appName(nom)
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "6")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic"))
    if FMT == "iceberg":
        # A REMPLACER par la configuration du catalogue utilisee dans vos TP si elle differe
        b = (b.config("spark.sql.extensions",
                      "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
             .config(f"spark.sql.catalog.{CAT}", "org.apache.iceberg.spark.SparkCatalog")
             .config(f"spark.sql.catalog.{CAT}.type", os.getenv("CATALOG_TYPE", "hadoop"))
             .config(f"spark.sql.catalog.{CAT}.warehouse", WAREHOUSE))
    return b.getOrCreate()


def creer_tables(spark):
    for ns in ("bronze", "silver", "gold"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CAT}.{ns}")
    tx = ("tx_id string, carte_id string, montant double, ville string, lat double, lon double, "
          "commercant_id string, ts timestamp, fraude_injectee string")
    sv = "tx_id string, carte_id string, montant double, ville string, commercant_id string, ts timestamp, fraude_injectee string"
    al = SCHEMA_ALERTE
    ddl = {
        "bronze.transactions": f"({tx}) USING {FMT} {PART}",
        "bronze.alertes": f"({al}) USING {FMT} {PART}",
        "silver.transactions": f"({sv}) USING {FMT} {PART}",
        "silver.alertes": f"({al}) USING {FMT} {PART}",
        "gold.kpi_ville": f"(jour date, ville string, nb_tx bigint, montant_total double) USING {FMT} PARTITIONED BY (jour)",
        "gold.alertes_regle": f"(jour date, ville string, regle string, nb_alertes bigint) USING {FMT} PARTITIONED BY (jour)",
        "gold.moyenne_carte": f"(carte_id string, moyenne double) USING {FMT}",
    }
    for nom, corps in ddl.items():
        spark.sql(f"CREATE TABLE IF NOT EXISTS {t(nom)} {corps}")


def sql_moyennes(source):
    """Moyenne par carte, en ignorant les montants aberrants (> 3 x la mediane de la carte)
    pour que les fraudes ne gonflent pas la moyenne. N'utilise JAMAIS fraude_injectee."""
    return f"""
        WITH m AS (SELECT carte_id, percentile_approx(montant, 0.5) AS med
                   FROM {source} GROUP BY carte_id)
        SELECT s.carte_id, avg(s.montant) AS moyenne
        FROM {source} s JOIN m ON s.carte_id = m.carte_id
        WHERE s.montant < 3 * m.med GROUP BY s.carte_id"""
