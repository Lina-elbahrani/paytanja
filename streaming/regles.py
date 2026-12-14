"""Regles de detection. Aucune ne lit fraude_injectee."""
import pandas as pd
from pyspark.sql import functions as F

# ---------- Regle 1 : montant anormal (jointure flux - table statique) ----------
def alertes_montant(lot, moyennes, facteur=10.0):
    """lot : micro-batch de transactions ; moyennes : table Gold (carte_id, moyenne)."""
    j = lot.join(F.broadcast(moyennes), "carte_id", "left")
    # carte sans moyenne -> comparaison nulle -> pas d'alerte (limite a documenter)
    return (j.filter(F.col("montant") > facteur * F.col("moyenne"))
             .select("tx_id", F.lit("montant").alias("regle"),
                     F.lit(1.0).alias("score"), "ts"))


# ---------- Regle 2 : rafale (> 5 transactions d'une carte en 60 s, en event time) ----------
RAFALE_SORTIE = "tx_id string, regle string, score double, ts timestamp"
RAFALE_ETAT = "temps array<double>"
SEUIL, FENETRE, RETARD = 5, 60, 30       # > 5 paiements, fenetre 60 s, watermark 30 s


def rafale(key, pdfs, state):
    from pyspark.sql.streaming.state import GroupState  # noqa: F401  (documentation)
    if state.hasTimedOut:
        state.remove()
        return
    temps = list(state.get[0]) if state.exists else []
    lot = pd.concat(list(pdfs)).sort_values("ts")
    alertes = []
    for r in lot.itertuples():
        t = r.ts.timestamp()
        temps.append(t)
        if sum(1 for x in temps if t - FENETRE < x <= t) > SEUIL:
            alertes.append((r.tx_id, "rafale", 1.0, r.ts))
    dernier = max(temps)
    temps = [x for x in temps if x > dernier - (FENETRE + RETARD)]
    state.update((temps,))
    state.setTimeoutTimestamp(max(int((dernier + FENETRE + RETARD) * 1000),
                                  state.getCurrentWatermarkMs() + 1))
    yield pd.DataFrame(alertes, columns=["tx_id", "regle", "score", "ts"])
