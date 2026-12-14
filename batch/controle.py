"""Controle qualite BLOQUANT : une exception => code de sortie non nul => la tache Airflow echoue."""
import sys
from commun import VILLES, get_spark, t

MAX_REJET = 0.01      # au plus 1 % de lignes Bronze rejetees par le nettoyage


def main(spark, jour):
    erreurs = []
    b = spark.sql(f"SELECT count(*) n FROM {t('bronze.transactions')} WHERE to_date(ts) = DATE'{jour}'").first().n
    s = spark.sql(f"""SELECT count(*) n, count(DISTINCT tx_id) d,
        sum(int(montant <= 0 OR montant IS NULL)) neg,
        sum(int(ville IS NULL OR ville NOT IN ({",".join(repr(v) for v in VILLES)}))) ville_inconnue
        FROM {t('silver.transactions')} WHERE to_date(ts) = DATE'{jour}'""").first()
    a = spark.sql(f"""SELECT count(*) n, sum(int(score < 0 OR score > 1 OR score IS NULL)) score_invalide,
        sum(int(regle NOT IN ('montant','rafale','voyage','commercant'))) regle_inconnue
        FROM {t('silver.alertes')} WHERE to_date(ts) = DATE'{jour}'""").first()
    if s.n == 0:
        erreurs.append("Silver vide pour ce jour")
    if s.n != s.d:
        erreurs.append(f"tx_id en double: {s.n - s.d}")
    if s.neg:
        erreurs.append(f"montants invalides: {s.neg}")
    if s.ville_inconnue:
        erreurs.append(f"villes inconnues: {s.ville_inconnue}")
    if b and (b - s.n) / b > MAX_REJET:
        erreurs.append(f"trop de lignes rejetees: {b - s.n}/{b}")
    if a.score_invalide or a.regle_inconnue:
        erreurs.append(f"alertes invalides: score={a.score_invalide}, regle={a.regle_inconnue}")
    if erreurs:
        raise SystemExit("CONTROLE QUALITE ECHOUE: " + " ; ".join(erreurs))
    print(f"controle OK pour {jour}: bronze={b} silver={s.n} alertes={a.n}")


if __name__ == "__main__":
    main(get_spark("controle"), sys.argv[1])
