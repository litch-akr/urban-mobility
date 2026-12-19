# batch/ — exploration et modèle (à faire)

Ordre conseillé (après 2–3 jours de collecte) :

1. `01_explore.py` : lire `hdfs://namenode:9000/velib/stations_history` (Parquet), compter les relevés,
   stations, taux de remplissage moyen par heure, % de relevés EMPTY / FULL.
2. `02_join_weather.py` : croiser l'historique avec la météo (arrondir à l'heure ou au quart d'heure).
3. `03_train_model.py` : construire la cible « la station sera vide dans 30 min »
   (fonction `lead()` sur une fenêtre par station), features = heure, jour, remplissage actuel,
   tendance sur 15 min, météo. Modèle : `RandomForestClassifier` ou `LogisticRegression` (MLlib).
   Découpe **temporelle** : entraînement sur le début, test sur la fin.
4. `04_predict_to_mongo.py` : écrire les prédictions dans MongoDB (`velib.predictions`).
5. Mesurer le taux de réussite des prédictions après coup (prédit vs réel 30 min plus tard).
