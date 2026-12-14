"""Test de redemarrage : total et distincts doivent etre egaux, et egaux aux messages confirmes."""
from commun import get_spark, t

if __name__ == "__main__":
    s = get_spark("compter")
    for nom in ("bronze.transactions", "bronze.alertes"):
        print(nom, s.sql(f"SELECT count(*) AS total, count(DISTINCT tx_id) AS distincts FROM {t(nom)}").first())
