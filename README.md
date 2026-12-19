# Velib-Flow — Mobilité urbaine : vélos en libre-service (Sujet 5)

Projet BPMN et Big Data + Ingénierie des Données — FSTM 2026/2027
Membres du groupe : _à compléter_

## 1. Contexte
Un opérateur de vélos en libre-service veut savoir quelles stations vont se vider dans les 30 prochaines
minutes, pour envoyer ses camions de rééquilibrage au bon endroit, et comprendre l'usage selon l'heure,
le jour et la météo.

## 2. Architecture
_Insérer ici les deux schémas (fonctionnel et technique) dans `docs/` ou `big-data/results/`._

Flux : Vélib' GBFS + Open-Meteo → Kafka → Spark (streaming + MLlib) → MongoDB (état courant, prédictions)
+ HDFS (historique Parquet) → Talend → MySQL (entrepôt) → Power BI.

## 3. Lancement
```bash
docker compose up -d --build         # démarre toute la plateforme, collecte comprise
docker compose ps                    # vérifier que tout est "running"
docker logs -f velib-producer        # voir les messages envoyés chaque minute
```
Interfaces : Kafka UI http://localhost:8080 · HDFS http://localhost:9870 · Mongo Express http://localhost:8081

Job de streaming :
```bash
docker exec -it spark /opt/spark/bin/spark-submit \
  --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.mongodb.spark:mongo-spark-connector_2.12:10.3.0 \
  /opt/big-data/streaming/stream_fill_rate.py
```
MySQL (XAMPP) : exécuter `data-engineering/sql/01_create_warehouse.sql` dans phpMyAdmin.

> **Important :** la collecte (service `producer`) doit tourner en continu dès le début : il n'existe pas d'historique Vélib' à télécharger.

## 4. Données
- Vélib' Métropole, flux GBFS : https://velib-metropole-opendata.smovengo.cloud/opendata/Velib_Metropole/gbfs.json
- Open-Meteo : https://open-meteo.com

## 5. Résultats Big Data
_À compléter (chiffres mesurés, captures)._

## 6. Entrepôt
Grain : une ligne = l'état d'une station à un quart d'heure (periodic snapshot). SCD2 sur `dim_station`.
_Schéma et justification à compléter._

## 7. Tableau de bord Power BI
_Captures à ajouter._
