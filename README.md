# PayTanja : détection de fraude en temps réel

Mini-projet Big Data (Master Sécurité IT et Big Data, FST Tanger, 2025-2026).
Chaîne de bout en bout : générateur de transactions → Kafka → Spark Structured Streaming → Cassandra + Iceberg (Bronze/Silver/Gold) → Airflow, avec deux règles obligatoires et des bonus.



## Architecture

```
Producteur Python ──► Kafka (transactions, 6 partitions, RF 3, clé carte_id)
                          │
                          ▼
              Spark Structured Streaming
   ┌──────────┬───────────┬───────────┬────────────┬──────────────┐
   ▼          ▼           ▼           ▼            ▼              ▼
 Bronze    règle       règle       règle        Cassandra     Bronze
(Iceberg)  montant     rafale      voyage       20 dernières  alertes
           + commerçant                          tx / carte
                  │         │          │
                  └─────────┴──────────┘
                          ▼
                 Kafka (topic alertes)

Airflow (quotidien) : Bronze → Silver → contrôle qualité (bloquant) → Gold
Gold (moyenne par carte) ──► relue en jointure stream-statique par la règle montant
Gold ──► export CSV ──► Grafana (bonus)
```

| Composant | Version / choix |
|---|---|
| Kafka | apache/kafka 3.9.0, 3 brokers KRaft |
| Spark | 4.1.0, `local[2]`, dans un conteneur |
| Iceberg | 1.12.0, catalogue Hadoop `lake`, warehouse `data/warehouse` |
| Cassandra | 5.0, 1 nœud, datacenter `dc_tanger` |
| Airflow | DAG `paytanja_quotidien` |

## Prérequis

Docker Desktop (intégration WSL activée), WSL Ubuntu, Python 3 avec `confluent-kafka`, 8 Go de RAM.

```bash
python3 -m venv .venv && source .venv/bin/activate
pip install -r requirements.txt
```

## Démarrage

```bash
make up                 # Kafka x3, Cassandra, Spark
make topics             # topics transactions et alertes (6 partitions, RF 3, min ISR 2)
make cassandra          # keyspace et table
make producteur         # générateur (acks=all, idempotence, clé carte_id)
make app                # toutes les requêtes streaming (ou ONLY=montant,rafale,voyage)
make init-moyennes      # table initiale des moyennes (après ~10 min de données)
make batch JOUR=AAAA-MM-JJ   # Silver, contrôle qualité, Gold
make evaluation         # précision/rappel par règle → docs/evaluation.csv
make stop-app           # arrête proprement les requêtes Spark
```

Injection de fraudes à la demande : `echo montant > injecter.txt` (ou `rafale`, `commercant`, `voyage`).
Latence : `make latence`.

## Règles de détection (temps d'événement, watermark 30 s)

| Règle | Logique | Type |
|---|---|---|
| montant | montant > 10 × moyenne de la carte (jointure stream-statique avec Gold, moyenne tronquée à 3 × la médiane) | obligatoire |
| rafale | plus de 5 transactions de la même carte en 60 s (`applyInPandasWithState`) | obligatoire |
| commercant | commerçant dans une liste de surveillance | bonus |
| voyage | deux transactions de la même carte à plus de 300 km en moins de 30 min | bonus |

## Choix techniques

- **Kafka** : 6 partitions, RF 3, `min.insync.replicas=2`, `acks=all` + idempotence ; test de panne d'un broker sans perte (14146 confirmés, 0 erreur).
- **Bronze sans doublon** : checkpoint + `foreachBatch` + `MERGE INTO` sur `tx_id`. Test de redémarrage brutal : 28 450 lignes pour 28 450 `tx_id` distincts, égal au total des offsets Kafka.
- **Cassandra** : `PRIMARY KEY ((carte_id), ts, tx_id)` avec `CLUSTERING ORDER BY (ts DESC, tx_id ASC)` : les 20 dernières transactions d'une carte avec un simple `LIMIT 20`. Un seul nœud en TP ; en production RF 3 et `LOCAL_QUORUM` en lecture et en écriture.
- **Airflow** : `silver >> controle >> gold`, idempotent (`INSERT OVERWRITE` à écrasement dynamique de partitions). Le contrôle qualité échoue (code de sortie non nul) et bloque Gold si le taux de rejet dépasse 1 %, si Silver est vide, ou en cas de doublon ou de valeur invalide.

## Résultats

Débit mesuré : environ 31 tx/s.

Évaluation sur Silver (vérité terrain : champ `fraude_injectee` du générateur) :

| Règle | Vrais positifs | Faux positifs | Faux négatifs | Précision | Rappel |
|---|---|---|---|---|---|
| montant | 2483 | 1109 | 485 | 0,691 | 0,837 |
| rafale | 444 | 137 | 0 | 0,764 | 1,0 |
| commercant | 47 | 55 | 0 | 0,461 | 1,0 |
| voyage | 25 | 25 | 0 | 0,5 | 1,0 |

Latence de bout en bout (mesure avant l'ajout des règles bonus, n = 15 alertes) : médiane 5,87 s, maximum 11,09 s. **L'objectif de moins de 5 s n'est pas atteint** ; causes probables : concurrence entre les requêtes Spark sur 2 cœurs et micro-batchs de 2 s.

Analyse critique des règles : voir le rapport (section 8 et section 12).

## Bonus

1. **Règles « commerçant à risque » et « voyage impossible »** (`streaming/regles.py`, `outils/appliquer_bonus.py`).
2. **Pseudonymisation de `carte_id`** dès l'ingestion : HMAC-SHA256 tronqué à 16 caractères, activée par `PSEUDO_KEY=... make producteur`. Après activation, relancer `make init-moyennes`.
3. **Tableau de bord Grafana** : `make dashboard JOUR=...` exporte des CSV (`docs/grafana/`), servis par un petit serveur et lus par Grafana (plugin Infinity). Lancement : `docker compose -f docker-compose.yml -f docker-compose.grafana.yml up -d csv grafana`, puis http://localhost:3000.

Note de conformité loi 09-08 : la pseudonymisation n'est pas une anonymisation ; les données restent à caractère personnel tant que la clé existe. La clé est fournie par variable d'environnement et ne doit jamais être versionnée. En production : durée de conservation définie, information des clients, formalités auprès de la CNDP.

## Structure du dépôt

```
producer/    générateur Kafka          streaming/   requêtes Spark (règles, sinks)
batch/       silver, contrôle, gold    dags/        DAG Airflow
cql/         schéma Cassandra          outils/      latence, comptage des offsets
docs/        évaluation et CSV         tests/       test local
```

## Limites

- Environnement de TP : un seul nœud Cassandra, Spark en `local[2]`.
- Données synthétiques : les taux de précision et de rappel dépendent du générateur.
- Une carte nouvelle n'a pas de moyenne avant le prochain batch quotidien.
- Les requêtes Spark partagent deux cœurs ; la latence médiane dépasse l'objectif de 5 s.

