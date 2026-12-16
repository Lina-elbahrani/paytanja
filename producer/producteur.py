"""Generateur de paiements PayTanja (ecrit dans le topic Kafka 'transactions').

Fraudes injectees (champ fraude_injectee, utilise UNIQUEMENT pour l'evaluation) :
  - 'montant' : montant de 8 a 20 fois la moyenne de la carte (la regle detecte > 10 fois)
  - 'rafale'  : 6e paiement et suivants d'une rafale (la regle detecte > 5 en 60 s)
Cas legitimes qui ressemblent a des fraudes (ils font baisser la precision) :
  - gros achat a 10,5-14 fois la moyenne ; salve legitime de 6 paiements en 30 s.
Declenchement a la demande pour la demo : echo montant > injecter.txt  (ou rafale)
"""
import hmac, hashlib, json, os, random, sys, time, uuid
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone

VILLES = {"Tanger": (35.7595, -5.8340), "Casablanca": (33.5731, -7.5898),
          "Rabat": (34.0209, -6.8416), "Marrakech": (31.6295, -7.9811),
          "Fes": (34.0181, -5.0078), "Agadir": (30.4278, -9.5981)}
DEBIT = int(os.getenv("DEBIT", "25"))                 # transactions par seconde (>= 20)
INJECT = os.getenv("INJECT_FILE", "injecter.txt")
CLE_PSEUDO = os.getenv("PSEUDO_KEY")                  # bonus : pseudonymisation de carte_id

ref = random.Random(42)                               # memes cartes a chaque lancement
CARTES = {f"C{i:04d}": (ref.uniform(50, 500), ref.choice(list(VILLES))) for i in range(500)}
COMMERCANTS = [f"M{i:03d}" for i in range(100)]
RISQUE = ["M013", "M047", "M088"]                      # liste de surveillance (meme liste que streaming/regles.py)
SAINS = [m for m in COMMERCANTS if m not in RISQUE]


def km(la1, lo1, la2, lo2):
    from math import asin, cos, radians, sin, sqrt
    a = sin(radians(la2 - la1) / 2) ** 2 + cos(radians(la1)) * cos(radians(la2)) * sin(radians(lo2 - lo1) / 2) ** 2
    return 12742 * asin(sqrt(a))


LOIN = {c: [v for v in VILLES if km(*VILLES[c], *VILLES[v]) > 300] for c in VILLES}   # villes a > 300 km


def pseudonymiser(carte):
    return hmac.new(CLE_PSEUDO.encode(), carte.encode(), hashlib.sha256).hexdigest()[:16]


class Generateur:
    def __init__(self, base=None):
        self.base = base                  # date de depart pour une simulation ; None = heure reelle
        self.paquet, self.bloquees, self.rafales = [], {}, []
        self.hist = defaultdict(deque)    # horaires d'emission par carte (60 dernieres secondes)
        self.prochaine, self.cycle, self.demande = 0, 0, None

    def horodatage(self, t):
        d = datetime.now(timezone.utc) if self.base is None else self.base + timedelta(seconds=t)
        return d.strftime("%Y-%m-%dT%H:%M:%S.") + f"{d.microsecond // 1000:03d}Z"

    def libre(self, t):
        return random.choice([c for c in CARTES if self.bloquees.get(c, 0) <= t])

    def carte_normale(self, t):
        # paquet melange : chaque carte paie une fois par passage (~20 s), jamais en rafale par hasard
        while True:
            if not self.paquet:
                self.paquet = list(CARTES)
                random.shuffle(self.paquet)
            c = self.paquet.pop()
            if self.bloquees.get(c, 0) <= t:
                return c

    def transaction(self, carte, montant, t, etiquette=None, ville=None):
        h = self.hist[carte]
        h.append(t)
        while h[0] <= t - 60:
            h.popleft()
        if etiquette == "rafale" and len(h) <= 5:   # fraude seulement a partir du 6e paiement
            etiquette = None
        ville = ville or CARTES[carte][1]
        if etiquette == "commercant":
            commercant = random.choice(RISQUE)
        elif random.random() < 0.002:                # visite legitime d'un commercant surveille (faux positif)
            commercant = random.choice(RISQUE)
        else:
            commercant = random.choice(SAINS)
        return {"tx_id": str(uuid.uuid4()),
                "carte_id": pseudonymiser(carte) if CLE_PSEUDO else carte,
                "montant": round(montant, 2), "ville": ville,
                "lat": VILLES[ville][0], "lon": VILLES[ville][1],
                "commercant_id": commercant,
                "ts": self.horodatage(t), "fraude_injectee": etiquette}

    def planifier(self, t):
        c = self.libre(t)
        vraie = self.cycle % 2 == 0           # une vraie rafale, puis une salve legitime, en alternance
        self.cycle += 1
        n, pas = (8, 4) if vraie else (6, 6)
        self.bloquees[c] = t + 60 + n * pas + 60      # carte calme 60 s avant et apres
        self.rafales.append({"carte": c, "quand": t + 60, "restant": n, "pas": pas, "vraie": vraie})

    def suivante(self, t):
        if self.demande == "rafale":
            c = self.libre(t)
            self.bloquees[c] = t + 30
            self.rafales.append({"carte": c, "quand": t, "restant": 8, "pas": 1, "vraie": True})
        elif self.demande == "commercant":
            c = self.libre(t)
            self.demande = None
            return self.transaction(c, CARTES[c][0] * random.uniform(0.5, 1.5), t, "commercant")
        elif self.demande == "voyage":
            c = self.libre(t)
            self.demande = None
            return self.transaction(c, CARTES[c][0] * random.uniform(0.5, 1.5), t, "voyage",
                                    ville=random.choice(LOIN[CARTES[c][1]]))
        elif self.demande == "montant":
            c = self.libre(t)
            self.demande = None
            return self.transaction(c, CARTES[c][0] * 15, t, "montant")
        self.demande = None
        if t >= self.prochaine:
            self.planifier(t)
            self.prochaine = t + 120
        for r in self.rafales:
            if r["quand"] <= t:
                r["restant"] -= 1
                r["quand"] = t + r["pas"]
                if r["restant"] == 0:
                    self.rafales.remove(r)
                return self.transaction(r["carte"], CARTES[r["carte"]][0] * random.uniform(0.5, 1.5),
                                        t, "rafale" if r["vraie"] else None)
        c = self.carte_normale(t)
        moy, x = CARTES[c][0], random.random()
        if x < 0.005:
            return self.transaction(c, moy * random.uniform(8, 20), t, "montant")
        if x < 0.007:
            return self.transaction(c, moy * random.uniform(10.5, 14), t)   # gros achat legitime
        if x < 0.0085:                      # paiement chez un commercant surveille
            return self.transaction(c, moy * random.uniform(0.5, 1.5), t, "commercant")
        if x < 0.0095:                      # voyage impossible : meme carte, ville a > 300 km
            return self.transaction(c, moy * random.uniform(0.5, 1.5), t, "voyage",
                                    ville=random.choice(LOIN[CARTES[c][1]]))
        return self.transaction(c, moy * random.uniform(0.5, 1.5), t)


def main():
    from confluent_kafka import Producer
    p = Producer({"bootstrap.servers": os.getenv("BOOTSTRAP", "localhost:9092"),
                  "acks": "all", "enable.idempotence": True})
    compteur = {"ok": 0, "erreur": 0}

    def livraison(err, msg):
        compteur["erreur" if err else "ok"] += 1

    gen, suivant = Generateur(), time.monotonic()
    try:
        while True:
            if os.path.exists(INJECT):
                with open(INJECT) as f:
                    gen.demande = f.read().strip()
                os.remove(INJECT)
            tx = gen.suivante(time.monotonic())
            p.produce("transactions", key=tx["carte_id"], value=json.dumps(tx), on_delivery=livraison)
            p.poll(0)
            if tx["fraude_injectee"]:
                print("FRAUDE", tx["fraude_injectee"], tx["carte_id"], tx["tx_id"], flush=True)
            suivant += 1 / DEBIT
            time.sleep(max(0, suivant - time.monotonic()))
    except KeyboardInterrupt:
        pass
    finally:
        p.flush()
        print("confirmes:", compteur["ok"], "erreurs:", compteur["erreur"])


if __name__ == "__main__":
    if "--dry" in sys.argv:        # affiche des transactions sans Kafka
        g = Generateur(base=datetime.now(timezone.utc))
        for i in range(int(sys.argv[sys.argv.index("--dry") + 1]) if len(sys.argv) > sys.argv.index("--dry") + 1 else 20):
            print(json.dumps(g.suivante(i / DEBIT)))
    else:
        main()
