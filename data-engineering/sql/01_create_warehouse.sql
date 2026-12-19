-- Entrepôt Vélib' (MySQL / XAMPP)
-- Grain : une ligne de fait = l'état d'UNE station à UN quart d'heure (periodic snapshot)

CREATE DATABASE IF NOT EXISTS velib_dw CHARACTER SET utf8mb4;
USE velib_dw;

-- Dimension date
CREATE TABLE IF NOT EXISTS dim_date (
  date_key     INT PRIMARY KEY,          -- ex. 20261218
  full_date    DATE NOT NULL,
  day_of_week  TINYINT NOT NULL,         -- 1 = lundi
  day_name     VARCHAR(10) NOT NULL,
  is_weekend   BOOLEAN NOT NULL,
  month        TINYINT NOT NULL,
  year         SMALLINT NOT NULL
);

-- Dimension heure / quart d'heure
CREATE TABLE IF NOT EXISTS dim_time (
  time_key     SMALLINT PRIMARY KEY,     -- ex. 1415 pour 14:15
  hour         TINYINT NOT NULL,
  quarter_hour TINYINT NOT NULL,         -- 0, 15, 30, 45
  day_period   VARCHAR(15) NOT NULL      -- matin, midi, soir, nuit
);

-- Dimension station : SCD type 2 (la capacité peut changer)
CREATE TABLE IF NOT EXISTS dim_station (
  station_sk   INT AUTO_INCREMENT PRIMARY KEY,   -- clé de substitution
  station_id   VARCHAR(20) NOT NULL,             -- clé métier
  station_code VARCHAR(20),
  name         VARCHAR(150),
  lat          DECIMAL(9,6),
  lon          DECIMAL(9,6),
  capacity     SMALLINT,
  valid_from   DATETIME NOT NULL,
  valid_to     DATETIME NULL,                    -- NULL = version courante
  is_current   BOOLEAN NOT NULL DEFAULT TRUE,
  INDEX idx_station_bk (station_id, is_current)
);

-- Dimension météo (une ligne par tranche météo)
CREATE TABLE IF NOT EXISTS dim_weather (
  weather_key   INT AUTO_INCREMENT PRIMARY KEY,
  weather_code  SMALLINT NOT NULL,
  weather_label VARCHAR(40),             -- ciel dégagé, pluie, ...
  temp_band     VARCHAR(15),             -- froid / doux / chaud
  rain_band     VARCHAR(15),             -- sec / pluie faible / pluie forte
  UNIQUE KEY uq_weather (weather_code, temp_band, rain_band)
);

-- Table de faits : periodic snapshot toutes les 15 minutes
CREATE TABLE IF NOT EXISTS fact_station_snapshot (
  date_key            INT NOT NULL,
  time_key            SMALLINT NOT NULL,
  station_sk          INT NOT NULL,
  weather_key         INT NOT NULL,
  bikes_available     SMALLINT,
  mechanical_bikes    SMALLINT,
  ebikes              SMALLINT,
  docks_available     SMALLINT,
  fill_rate           DECIMAL(5,4),
  is_empty            BOOLEAN,
  is_full             BOOLEAN,
  predicted_empty_30m BOOLEAN NULL,      -- prédiction du modèle
  PRIMARY KEY (date_key, time_key, station_sk),   -- empêche les doublons au rechargement
  FOREIGN KEY (date_key)    REFERENCES dim_date(date_key),
  FOREIGN KEY (time_key)    REFERENCES dim_time(time_key),
  FOREIGN KEY (station_sk)  REFERENCES dim_station(station_sk),
  FOREIGN KEY (weather_key) REFERENCES dim_weather(weather_key)
);

-- Journal ETL et rejets (utilisés par les jobs Talend)
CREATE TABLE IF NOT EXISTS etl_log (
  run_id INT AUTO_INCREMENT PRIMARY KEY,
  job_name VARCHAR(80), started_at DATETIME, ended_at DATETIME,
  rows_read INT, rows_loaded INT, rows_rejected INT, status VARCHAR(20)
);
CREATE TABLE IF NOT EXISTS etl_rejects (
  reject_id INT AUTO_INCREMENT PRIMARY KEY,
  job_name VARCHAR(80), rejected_at DATETIME, reason VARCHAR(200), raw_record TEXT
);
