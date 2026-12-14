"""Mesure le delai entre l'horodatage de la transaction (ts) et la reception de l'alerte.
  BOOTSTRAP=localhost:9092 python outils/latence.py 60     (ecoute 60 s, affiche mediane et maximum)"""
import json, os, statistics, sys, time
from datetime import datetime, timezone
from confluent_kafka import Consumer

c = Consumer({"bootstrap.servers": os.getenv("BOOTSTRAP", "localhost:9092"),
              "group.id": f"latence-{time.time()}", "auto.offset.reset": "latest"})
c.subscribe(["alertes"])
fin, delais = time.time() + float(sys.argv[1] if len(sys.argv) > 1 else 60), []
while time.time() < fin:
    m = c.poll(1.0)
    if m is None or m.error():
        continue
    a = json.loads(m.value())
    ts = datetime.fromisoformat(a["ts"].replace("Z", "+00:00"))
    d = (datetime.now(timezone.utc) - ts).total_seconds()
    delais.append(d)
    print(f'{a["regle"]:8s} {a["tx_id"][:8]}  {d:5.2f} s')
if delais:
    print(f"n={len(delais)} mediane={statistics.median(delais):.2f}s max={max(delais):.2f}s (objectif < 5 s)")
