"""Ajoute les regles bonus 'commercant' (liste de surveillance) et 'voyage' (voyage impossible).
Usage (depuis ~/paytanja) : python3 outils/appliquer_bonus.py   (sans danger si relance)."""

def patch(chemin, ancien, nouveau):
    s = open(chemin, encoding="utf8").read()
    if nouveau in s:
        print("deja applique:", chemin); return
    assert s.count(ancien) == 1, f"motif introuvable dans {chemin}: {ancien[:50]!r}"
    open(chemin, "w", encoding="utf8").write(s.replace(ancien, nouveau))
    print("ok:", chemin)

# ---------------- producteur ----------------
P = "producer/producteur.py"
patch(P, 'COMMERCANTS = [f"M{i:03d}" for i in range(100)]\n',
'''COMMERCANTS = [f"M{i:03d}" for i in range(100)]
RISQUE = ["M013", "M047", "M088"]                      # liste de surveillance (meme liste que streaming/regles.py)
SAINS = [m for m in COMMERCANTS if m not in RISQUE]


def km(la1, lo1, la2, lo2):
    from math import asin, cos, radians, sin, sqrt
    a = sin(radians(la2 - la1) / 2) ** 2 + cos(radians(la1)) * cos(radians(la2)) * sin(radians(lo2 - lo1) / 2) ** 2
    return 12742 * asin(sqrt(a))


LOIN = {c: [v for v in VILLES if km(*VILLES[c], *VILLES[v]) > 300] for c in VILLES}   # villes a > 300 km
''')
patch(P, '    def transaction(self, carte, montant, t, etiquette=None):\n',
         '    def transaction(self, carte, montant, t, etiquette=None, ville=None):\n')
patch(P, '        ville = CARTES[carte][1]\n        return {',
'''        ville = ville or CARTES[carte][1]
        if etiquette == "commercant":
            commercant = random.choice(RISQUE)
        elif random.random() < 0.002:                # visite legitime d'un commercant surveille (faux positif)
            commercant = random.choice(RISQUE)
        else:
            commercant = random.choice(SAINS)
        return {''')
patch(P, '"commercant_id": random.choice(COMMERCANTS),', '"commercant_id": commercant,')
patch(P, '''        elif self.demande == "montant":''',
'''        elif self.demande == "commercant":
            c = self.libre(t)
            self.demande = None
            return self.transaction(c, CARTES[c][0] * random.uniform(0.5, 1.5), t, "commercant")
        elif self.demande == "voyage":
            c = self.libre(t)
            self.demande = None
            return self.transaction(c, CARTES[c][0] * random.uniform(0.5, 1.5), t, "voyage",
                                    ville=random.choice(LOIN[CARTES[c][1]]))
        elif self.demande == "montant":''')
patch(P, '''            return self.transaction(c, moy * random.uniform(10.5, 14), t)   # gros achat legitime
''',
'''            return self.transaction(c, moy * random.uniform(10.5, 14), t)   # gros achat legitime
        if x < 0.0085:                      # paiement chez un commercant surveille
            return self.transaction(c, moy * random.uniform(0.5, 1.5), t, "commercant")
        if x < 0.0095:                      # voyage impossible : meme carte, ville a > 300 km
            return self.transaction(c, moy * random.uniform(0.5, 1.5), t, "voyage",
                                    ville=random.choice(LOIN[CARTES[c][1]]))
''')

# ---------------- regles ----------------
R = "streaming/regles.py"
s = open(R, encoding="utf8").read()
if "def voyage" not in s:
    s += '''

# ---------- Bonus : commercant a risque (liste de surveillance) ----------
COMMERCANTS_RISQUE = ["M013", "M047", "M088"]


def alertes_commercant(lot):
    return (lot.filter(F.col("commercant_id").isin(COMMERCANTS_RISQUE))
               .select("tx_id", F.lit("commercant").alias("regle"), F.lit(1.0).alias("score"), "ts"))


# ---------- Bonus : voyage impossible (> 300 km en moins de 30 min, event time) ----------
VOYAGE_ETAT = "t double, lat double, lon double"
DISTANCE_KM, DUREE_S = 300, 30 * 60


def distance_km(la1, lo1, la2, lo2):
    from math import asin, cos, radians, sin, sqrt
    a = sin(radians(la2 - la1) / 2) ** 2 + cos(radians(la1)) * cos(radians(la2)) * sin(radians(lo2 - lo1) / 2) ** 2
    return 12742 * asin(sqrt(a))


def voyage(key, pdfs, state):
    if state.hasTimedOut:
        state.remove()
        return
    prec = tuple(state.get) if state.exists else None
    lot = pd.concat(list(pdfs)).sort_values("ts")
    alertes = []
    for r in lot.itertuples():
        t = r.ts.timestamp()
        if prec and 0 <= t - prec[0] <= DUREE_S and distance_km(prec[1], prec[2], r.lat, r.lon) > DISTANCE_KM:
            alertes.append((r.tx_id, "voyage", 1.0, r.ts))
        prec = (t, r.lat, r.lon)
    state.update(prec)
    state.setTimeoutTimestamp(max(int((prec[0] + DUREE_S + RETARD) * 1000), state.getCurrentWatermarkMs() + 1))
    yield pd.DataFrame(alertes, columns=["tx_id", "regle", "score", "ts"])
'''
    open(R, "w", encoding="utf8").write(s); print("ok:", R)

# ---------------- application streaming ----------------
A = "streaming/app.py"
patch(A, '        sinks.ecrire_alertes_kafka(regles.alertes_montant(lot, s.table(t("gold.moyenne_carte"))))',
'''        alertes = regles.alertes_montant(lot, s.table(t("gold.moyenne_carte"))).union(regles.alertes_commercant(lot))
        sinks.ecrire_alertes_kafka(alertes)''')
patch(A, 'REQUETES = {', '''def q_voyage(spark):
    tx = lire(spark, "transactions", SCHEMA_TX).select("tx_id", "carte_id", "ts", "lat", "lon") \\
        .withWatermark("ts", f"{regles.RETARD} seconds")
    alertes = tx.groupBy("carte_id").applyInPandasWithState(
        regles.voyage, regles.RAFALE_SORTIE, regles.VOYAGE_ETAT, "append",
        GroupStateTimeout.EventTimeTimeout)
    sortie = alertes.select(F.col("tx_id").alias("key"),
                            F.to_json(F.struct("tx_id", "regle", "score", "ts")).alias("value"))
    return (sortie.writeStream.queryName("voyage").format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP).option("topic", "alertes")
            .option("checkpointLocation", f"{CHK}/voyage").outputMode("append")
            .trigger(processingTime="2 seconds").start())


REQUETES = {''')
patch(A, '"montant": q_montant, "rafale": q_rafale}', '"montant": q_montant, "rafale": q_rafale, "voyage": q_voyage}')

# ---------------- evaluation ----------------
patch("batch/evaluation.py", 'REGLES = ["montant", "rafale"]', 'REGLES = ["montant", "rafale", "commercant", "voyage"]')
