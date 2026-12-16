"""Precision et rappel de chaque regle, calcules sur Silver avec fraude_injectee (evaluation seulement)."""
import os
from commun import get_spark, t

REGLES = ["montant", "rafale", "commercant", "voyage"]


def calculer(spark):
    return spark.sql(f"""
        WITH regles AS (SELECT explode(array({",".join(repr(r) for r in REGLES)})) AS regle),
        a AS (SELECT DISTINCT tx_id, regle FROM {t('silver.alertes')}),
        j AS (SELECT r.regle, a.tx_id IS NOT NULL AS alerte,
                     coalesce(x.fraude_injectee = r.regle, false) AS fraude
              FROM {t('silver.transactions')} x CROSS JOIN regles r
              LEFT JOIN a ON a.tx_id = x.tx_id AND a.regle = r.regle)
        SELECT regle,
               sum(int(alerte AND fraude)) AS vrais_positifs,
               sum(int(alerte AND NOT fraude)) AS faux_positifs,
               sum(int(NOT alerte AND fraude)) AS faux_negatifs,
               round(sum(int(alerte AND fraude)) / nullif(sum(int(alerte)), 0), 3) AS precision_regle,
               round(sum(int(alerte AND fraude)) / nullif(sum(int(fraude)), 0), 3) AS rappel
        FROM j GROUP BY regle ORDER BY regle""")


if __name__ == "__main__":
    df = calculer(get_spark("evaluation"))
    df.show(truncate=False)
    out = os.getenv("OUT", "/app/docs/evaluation.csv")
    df.toPandas().to_csv(out, index=False)
    print("ecrit:", out)
