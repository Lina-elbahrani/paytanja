"""Silver -> Gold : KPI par jour/ville, alertes par regle, moyenne par carte (table lue par le streaming)."""
import sys
from commun import get_spark, sql_moyennes, t


def main(spark, jour):
    spark.sql(f"""INSERT OVERWRITE {t('gold.kpi_ville')} (jour, ville, nb_tx, montant_total)
        SELECT to_date(ts) AS jour, ville, count(*) AS nb_tx, sum(montant) AS montant_total
        FROM {t('silver.transactions')} WHERE to_date(ts) = DATE'{jour}' GROUP BY to_date(ts), ville""")
    spark.sql(f"""INSERT OVERWRITE {t('gold.alertes_regle')} (jour, ville, regle, nb_alertes)
        SELECT to_date(x.ts) AS jour, x.ville, a.regle, count(*) AS nb_alertes
        FROM {t('silver.alertes')} a JOIN {t('silver.transactions')} x ON a.tx_id = x.tx_id
        WHERE to_date(x.ts) = DATE'{jour}' GROUP BY to_date(x.ts), x.ville, a.regle""")
    # table entiere remplacee, de facon atomique : le streaming la relit avec REFRESH TABLE
    spark.sql(f"INSERT OVERWRITE {t('gold.moyenne_carte')} (carte_id, moyenne) {sql_moyennes(t('silver.transactions'))}")


if __name__ == "__main__":
    main(get_spark("gold"), sys.argv[1])
