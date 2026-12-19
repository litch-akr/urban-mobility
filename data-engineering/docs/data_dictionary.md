# Dictionnaire de données (à compléter au fur et à mesure)

Grain de `fact_station_snapshot` : **une ligne = l'état d'une station à un quart d'heure donné**.

| Table | Colonne | Type | Description |
|---|---|---|---|
| dim_station | station_sk | INT | Clé de substitution (une par version de station) |
| dim_station | station_id | VARCHAR | Identifiant Vélib' de la station (clé métier) |
| dim_station | capacity | SMALLINT | Nombre de bornes ; sa modification crée une nouvelle ligne (SCD2) |
| dim_station | valid_from / valid_to / is_current | DATETIME / BOOL | Période de validité de la version |
| fact_station_snapshot | bikes_available | SMALLINT | Vélos disponibles au relevé |
| fact_station_snapshot | fill_rate | DECIMAL | bikes_available / capacity |
| fact_station_snapshot | is_empty / is_full | BOOLEAN | Station sans vélo / sans borne libre |
| … | … | … | À compléter pour toutes les tables |
