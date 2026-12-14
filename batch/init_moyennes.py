"""A lancer UNE fois, apres ~10 minutes de producteur : remplit gold.moyenne_carte depuis Bronze
pour que la regle montant fonctionne avant le premier batch de nuit."""
from commun import creer_tables, get_spark, sql_moyennes, t


def main(spark):
    creer_tables(spark)
    spark.sql(f"INSERT OVERWRITE {t('gold.moyenne_carte')} {sql_moyennes(t('bronze.transactions'))}")
    print("cartes avec moyenne:", spark.table(t("gold.moyenne_carte")).count())


if __name__ == "__main__":
    main(get_spark("init_moyennes"))
