"""Ecrit des CSV agreges (depuis Gold) lus par Grafana."""
import os, shutil
from commun import get_spark, t

OUT = "/app/docs/grafana"
os.makedirs(OUT, exist_ok=True)
spark = get_spark("export-grafana")
requetes = {
    "tx_par_ville": "SELECT ville, SUM(nb_tx) AS transactions FROM {k} GROUP BY ville ORDER BY ville",
    "montant_total": "SELECT ROUND(SUM(montant_total), 2) AS montant_total FROM {k}",
    "alertes_par_regle": "SELECT regle, SUM(nb_alertes) AS alertes FROM {a} GROUP BY regle",
    "alertes_ville_regle": "SELECT ville, regle, SUM(nb_alertes) AS alertes FROM {a} GROUP BY ville, regle ORDER BY ville",
}
for nom, sql in requetes.items():
    df = spark.sql(sql.format(k=t("gold.kpi_ville"), a=t("gold.alertes_regle")))
    df.toPandas().to_csv(f"{OUT}/{nom}.csv", index=False)
    print("exporte:", nom, flush=True)
shutil.copy("/app/docs/evaluation.csv", f"{OUT}/evaluation.csv")
print("exporte: evaluation", flush=True)
