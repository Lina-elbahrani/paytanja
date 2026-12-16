# Cibles : make up | topics | cassandra | producteur | app | init-moyennes | batch | evaluation | compter
.RECIPEPREFIX = >
KAFKA   ?= kafka-1
SPARK   ?= spark
CASS    ?= cassandra-1
KBIN    ?= /opt/kafka/bin
BOOT_INT ?= kafka-1:9092
BOOT_EXT ?= localhost:19092
PKGS    ?= org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.4,org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.12.0
JOUR    ?= $(shell date -u +%F)
SUBMIT   = docker exec -e BOOTSTRAP=$(BOOT_INT) -e PYTHONPATH=/app:/app/streaming $(SPARK) /opt/spark/bin/spark-submit \
           --master "local[2]" --driver-memory 1500m --py-files /app/commun.py,/app/streaming/regles.py,/app/streaming/sinks.py --packages $(PKGS)

up:                       ## installation en une commande : services + topics + tables Cassandra
> docker compose --profile kafka up -d
> docker compose up -d cassandra-1
> $(MAKE) topics cassandra
> docker exec $(SPARK) pip install -q "pandas<3" "pyarrow<22" cassandra-driver

topics:
> until docker exec $(KAFKA) $(KBIN)/kafka-topics.sh --bootstrap-server $(BOOT_INT) --list >/dev/null 2>&1; do echo "attente de Kafka..."; sleep 5; done
> for T in transactions alertes; do docker exec $(KAFKA) $(KBIN)/kafka-topics.sh --bootstrap-server $(BOOT_INT) \
    --create --if-not-exists --topic $$T --partitions 6 --replication-factor 3 --config min.insync.replicas=2; done
> docker exec $(KAFKA) $(KBIN)/kafka-topics.sh --bootstrap-server $(BOOT_INT) --describe --topic transactions

cassandra:
> until docker exec $(CASS) cqlsh -e "DESCRIBE KEYSPACES" >/dev/null 2>&1; do echo "attente de Cassandra..."; sleep 5; done
> docker exec -i $(CASS) cqlsh < cql/schema.cql

producteur:
> BOOTSTRAP=$(BOOT_EXT) python producer/producteur.py

app:                      ## les 5 requetes de streaming (ou : make app ONLY=bronze,montant)
> $(SUBMIT) /app/streaming/app.py $(if $(ONLY),--only $(ONLY),)

init-moyennes:
> $(SUBMIT) /app/batch/init_moyennes.py

batch:                    ## make batch JOUR=2026-12-27
> $(SUBMIT) /app/batch/silver.py $(JOUR)
> $(SUBMIT) /app/batch/controle.py $(JOUR)
> $(SUBMIT) /app/batch/gold.py $(JOUR)

gold:                     ## affiche les tables Gold
> $(SUBMIT) /app/batch/afficher.py

evaluation:
> $(SUBMIT) /app/batch/evaluation.py

compter:                  ## test de redemarrage : total = distincts = messages confirmes
> $(SUBMIT) /app/batch/compter.py

test-controle:            ## doit ECHOUER (jour sans donnees) : prouve que le controle est bloquant
> -$(SUBMIT) /app/batch/controle.py 2020-01-01

latence:
> BOOTSTRAP=$(BOOT_EXT) python outils/latence.py 60

.PHONY: gold test-controle up topics cassandra producteur app init-moyennes batch evaluation compter latence

stop-app:                 ## arrete l'application de streaming
> docker exec $(SPARK) bash -c 'for d in /proc/[0-9]*; do tr "\0" " " < $$d/cmdline 2>/dev/null | grep -q "stream[i]ng/app.py" && kill $${d#/proc/}; done; true'

export-grafana:           ## ecrit les CSV du tableau de bord Grafana dans docs/grafana
> $(SUBMIT) /app/batch/export_grafana.py

dashboard:                ## tout en un : Silver+Gold, evaluation, export CSV (make dashboard JOUR=2026-12-15)
> $(MAKE) batch evaluation export-grafana
