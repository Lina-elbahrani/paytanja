# PayTanja : detection de fraude en temps reel

> Projet individuel. A COMPLETER avec vos chiffres et captures (les `...` sont a remplir).

## Architecture
(inserer le schema : generateur -> Kafka `transactions` -> Spark Structured Streaming ->
alertes Kafka / Cassandra / Iceberg Bronze ; Airflow : Bronze -> Silver -> Gold ; Gold -> jointure montant)

## Installation (une commande, puis lancement)
```bash
git clone <depot> && cd paytanja
make up            # services Kafka (3 brokers) + Cassandra, topics, table Cassandra
make app           # terminal 1 : les 5 requetes de streaming
make producteur    # terminal 2 : generateur (>= 20 tx/s)
make init-moyennes # apres ~10 min de producteur : premiere table des moyennes
make batch JOUR=$(date -u +%F)   # batch quotidien (sinon via Airflow)
make evaluation
```
Prerequis : Docker, 8 Go de RAM, Python 3.11+. Le conteneur Spark monte ce dossier dans `/app` et
`./data` dans `/data` (checkpoints et entrepot Iceberg). Si Spark echoue avec une erreur pyarrow
(`RecordBatch.slice`), installer `pandas<3` et `pyarrow<22` dans le conteneur.

## Choix justifies
| Sujet | Choix | Raison |
| --- | --- | --- |
| Topic `transactions` | 6 partitions, replication 3, cle `carte_id`, `min.insync.replicas=2` | ... |
| Producteur | `acks=all`, idempotence | ... |
| Watermark | 30 s | ... (retard toléré vs latence et taille de l'etat) |
| Cassandra | cle de partition `carte_id`, tri `ts DESC` | requete = 20 dernieres transactions d'une carte |
| Production Cassandra | RF=3 par datacenter, LOCAL_QUORUM en lecture et ecriture | 2 + 2 > 3 (TP2) |
| Bronze | MERGE sur `tx_id` + checkpoint | pas de doublon apres redemarrage |
| Moyennes | table Gold relue par `REFRESH TABLE` dans `foreachBatch` | prise en compte du batch quotidien sans redemarrer |

## Mise a jour quotidienne de la table des moyennes
...

## Resultats
- Latence mediane de l'alerte : ... s (objectif < 5 s), mesuree avec `make latence`.
- Test de redemarrage : total = distincts = messages confirmes = ... (capture).
- Precision / rappel : voir `docs/evaluation.csv` et l'analyse ci-dessous.

## Analyse critique (10 lignes)
...

## Ce qui ne marche pas / limites
- Le sink Kafka de Spark est *at-least-once* : une alerte peut etre republiee apres un crash (dedoublonnee dans Bronze).
- Une carte sans moyenne (nouvelle carte) ne declenche jamais la regle montant.
- ...

## Usage d'assistants IA
Declaration : j'ai utilise Claude pour ... (a preciser honnetement : ce que j'ai fait, ce que l'assistant a produit, ce que j'ai verifie).
