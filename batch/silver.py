"""Bronze -> Silver pour un jour. Idempotent : la partition du jour est remplacee."""
import sys
from commun import creer_tables, get_spark, t


def main(spark, jour):
    creer_tables(spark)
    spark.sql(f"""INSERT OVERWRITE {t('silver.transactions')}
        SELECT DISTINCT tx_id, carte_id, montant, ville, commercant_id, ts, fraude_injectee
        FROM {t('bronze.transactions')}
        WHERE to_date(ts) = DATE'{jour}' AND tx_id IS NOT NULL AND carte_id IS NOT NULL
          AND ts IS NOT NULL AND montant > 0""")
    spark.sql(f"""INSERT OVERWRITE {t('silver.alertes')}
        SELECT DISTINCT tx_id, regle, score, ts FROM {t('bronze.alertes')}
        WHERE to_date(ts) = DATE'{jour}' AND tx_id IS NOT NULL""")


if __name__ == "__main__":
    main(get_spark("silver"), sys.argv[1])
