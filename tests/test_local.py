"""Tests locaux sans Kafka ni Iceberg (Spark en mode local, tables Parquet).
Lancer :  cd paytanja && python tests/test_local.py"""
import os, sys, json, shutil, tempfile, random
os.environ.update(CAT="spark_catalog", FMT="parquet", PART="")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for d in ("", "producer", "streaming", "batch"):
    sys.path.insert(0, os.path.join(ROOT, d))
from datetime import datetime, timezone
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.streaming.state import GroupStateTimeout
import producteur, regles, commun

os.environ["PYTHONPATH"] = os.pathsep.join(os.path.join(ROOT, d) for d in ("", "producer", "streaming", "batch"))  # pour les workers Python
random.seed(7)
tmp = tempfile.mkdtemp()
spark = (SparkSession.builder.master("local[2]").appName("tests")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2")
         .config("spark.sql.warehouse.dir", tmp + "/wh").config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .config("spark.ui.enabled", "false").getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# 1. Generateur : etiquettes coherentes avec la regle ---------------------------------------
base = datetime(2026, 12, 12, 0, 0, 0, tzinfo=timezone.utc)
g = producteur.Generateur(base=base)
DEBIT, N = 25, 25 * 3600
txs = [g.suivante(i / DEBIT) for i in range(N)]
from collections import Counter, defaultdict, deque
etiq = Counter(x["fraude_injectee"] for x in txs)
hist, declenche = defaultdict(deque), []
for x in txs:
    ts = datetime.fromisoformat(x["ts"].replace("Z", "+00:00")).timestamp()
    h = hist[x["carte_id"]]; h.append(ts)
    while h[0] <= ts - 60: h.popleft()
    declenche.append(len(h) > 5)
faux_rafale = sum(1 for x, d in zip(txs, declenche) if d and x["fraude_injectee"] != "rafale")
rafale_non_decl = sum(1 for x, d in zip(txs, declenche) if x["fraude_injectee"] == "rafale" and not d)
print("1. etiquettes sur 1 h:", dict(etiq), "| declenchements non etiquetes (salves legitimes):", faux_rafale,
      "| rafales etiquetees non declenchees:", rafale_non_decl)
assert rafale_non_decl == 0 and 10 <= faux_rafale <= 20 and etiq["rafale"] >= 30 and etiq["montant"] > 300
assert max(x["ts"] for x in txs) > min(x["ts"] for x in txs)

# 2. from_json lit bien le timestamp (ms + Z) -----------------------------------------------
df = spark.createDataFrame([(json.dumps(txs[0]),)], "value string") \
    .select(F.from_json("value", commun.SCHEMA_TX).alias("j")).select("j.*")
assert df.first().ts is not None, "ts non lu"
print("2. from_json ts OK:", df.first().ts)

# 3. Regle montant (jointure avec la table des moyennes) -------------------------------------
bronze_dir = tmp + "/bronze_json"; os.makedirs(bronze_dir)
with open(bronze_dir + "/a.json", "w") as f:
    f.write("\n".join(json.dumps(x) for x in txs))
brz = spark.read.schema(commun.SCHEMA_TX).json(bronze_dir)
brz.createOrReplaceTempView("brz")
moy = spark.sql(commun.sql_moyennes("brz"))
vraie = {c: v[0] for c, v in producteur.CARTES.items()}
err = [abs(r.moyenne - vraie[r.carte_id]) / vraie[r.carte_id] for r in moy.collect()]
print(f"3. moyennes estimees: {len(err)} cartes, erreur relative moyenne {100*sum(err)/len(err):.1f} %")
assert len(err) == 500 and sum(err) / len(err) < 0.05
al = regles.alertes_montant(brz, moy).collect()
alertes_m = {a.tx_id for a in al}
vp = sum(1 for x in txs if x["tx_id"] in alertes_m and x["fraude_injectee"] == "montant")
fp = len(alertes_m) - vp
fn = sum(1 for x in txs if x["tx_id"] not in alertes_m and x["fraude_injectee"] == "montant")
print(f"   montant: VP={vp} FP={fp} FN={fn}  precision={vp/(vp+fp):.2f} rappel={vp/(vp+fn):.2f}")
assert 0.5 < vp / (vp + fp) < 0.95 and 0.6 < vp / (vp + fn) < 0.95
assert not [a for a in regles.alertes_montant(brz.limit(5).withColumn("carte_id", F.lit("INCONNUE")), moy).collect()]

# 4. Regle rafale en streaming reel (source fichiers, 1 fichier par micro-batch) -----------
flux = tmp + "/flux"; os.makedirs(flux)
for m in range(60):     # 1 fichier par minute simulee -> l'etat est conserve d'un micro-batch a l'autre
    part = [x for x in txs if f"T{m//60:02d}:{m%60:02d}" in x["ts"][10:17]]
    with open(f"{flux}/{m:03d}.json", "w") as f:
        f.write("\n".join(json.dumps({k: x[k] for k in ("tx_id", "carte_id", "ts")}) for x in part))
tx = (spark.readStream.schema("tx_id string, carte_id string, ts timestamp").option("maxFilesPerTrigger", 1)
      .json(flux).withWatermark("ts", "30 seconds"))
sortie = tx.groupBy("carte_id").applyInPandasWithState(
    regles.rafale, regles.RAFALE_SORTIE, regles.RAFALE_ETAT, "append", GroupStateTimeout.EventTimeTimeout)
q = (sortie.writeStream.format("memory").queryName("al_rafale").outputMode("append")
     .option("checkpointLocation", tmp + "/chk").trigger(availableNow=True).start())
q.awaitTermination()
obtenues = {r.tx_id for r in spark.table("al_rafale").collect()}
attendues = {x["tx_id"] for x, d in zip(txs, declenche) if d}
print(f"4. rafale streaming: {len(obtenues)} alertes, attendues {len(attendues)}, ecart {len(obtenues ^ attendues)}")
assert obtenues == attendues

# 5. Batch Silver / controle / Gold / evaluation (Parquet) ------------------------------------
import silver, controle, gold, evaluation, init_moyennes
commun.creer_tables(spark)
cols = [c.split()[0] for c in commun.SCHEMA_TX.split(", ")]
spark.createDataFrame(brz.collect(), commun.SCHEMA_TX).write.mode("append").insertInto("spark_catalog.bronze.transactions")
rafale_al = [(x["tx_id"], "rafale", 1.0) for x, d in zip(txs, declenche) if d]
montant_al = [(x["tx_id"], "montant", 1.0) for x in txs if x["tx_id"] in alertes_m]
tsd = {x["tx_id"]: x["ts"] for x in txs}
rows = [(i, r, s, datetime.fromisoformat(tsd[i].replace("Z", "+00:00"))) for i, r, s in rafale_al + montant_al]
spark.createDataFrame(rows, commun.SCHEMA_ALERTE).write.mode("append").insertInto("spark_catalog.bronze.alertes")
init_moyennes.main(spark)
JOUR = "2026-12-12"
silver.main(spark, JOUR); controle.main(spark, JOUR); gold.main(spark, JOUR)
n1 = [spark.table(f"spark_catalog.{t}").count() for t in ("silver.transactions", "silver.alertes", "gold.kpi_ville", "gold.alertes_regle", "gold.moyenne_carte")]
silver.main(spark, JOUR); controle.main(spark, JOUR); gold.main(spark, JOUR)     # 2e execution
n2 = [spark.table(f"spark_catalog.{t}").count() for t in ("silver.transactions", "silver.alertes", "gold.kpi_ville", "gold.alertes_regle", "gold.moyenne_carte")]
print("5. comptages 1re / 2e execution:", n1, n2)
assert n1 == n2 and n1[0] == len(txs) and n1[2] == 6
tot = spark.sql("SELECT sum(nb_alertes) s FROM spark_catalog.gold.alertes_regle").first().s
assert tot == len(rafale_al) + len(montant_al), (tot, len(rafale_al) + len(montant_al))
ev = {r.regle: r for r in evaluation.calculer(spark).collect()}
print("   evaluation:", {k: (v.precision_regle, v.rappel) for k, v in ev.items()})
assert abs(ev["montant"].precision_regle - vp / (vp + fp)) < 0.01 and abs(ev["rafale"].rappel - 1.0) < 1e-9

# controle qualite bloquant : 5 % de lignes invalides dans Bronze
bad = spark.createDataFrame([(f"bad{i}", "C0001", -5.0, "Tanger", 0.0, 0.0, "M001",
                              datetime(2026, 12, 12, 1, 0, tzinfo=timezone.utc), None) for i in range(5000)], commun.SCHEMA_TX)
bad.write.mode("append").insertInto("spark_catalog.bronze.transactions")
silver.main(spark, JOUR)
try:
    controle.main(spark, JOUR); raise AssertionError("le controle aurait du echouer")
except SystemExit as e:
    print("   controle bloquant OK:", str(e)[:90])
shutil.rmtree(tmp, ignore_errors=True)
print("TOUS LES TESTS OK")
