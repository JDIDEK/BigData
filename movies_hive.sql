-- Créer la base
CREATE DATABASE IF NOT EXISTS movies_db;

-- Déclarer la table externe
-- Le répertoire Hive contient uniquement la copie CSV à une ligne par film.
CREATE EXTERNAL TABLE IF NOT EXISTS movies_db.movies_raw (
  `index` STRING,
  budget STRING,
  genres STRING,
  homepage STRING,
  id STRING,
  keywords STRING,
  original_language STRING,
  original_title STRING,
  overview STRING,
  popularity STRING,
  production_companies STRING,
  production_countries STRING,
  release_date STRING,
  revenue STRING,
  runtime STRING,
  spoken_languages STRING,
  status STRING,
  tagline STRING,
  title STRING,
  vote_average STRING,
  vote_count STRING,
  `cast` STRING,
  crew STRING,
  director STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.OpenCSVSerde'
STORED AS TEXTFILE
LOCATION 'hdfs://namenode:9000/user/maria_dev/datasets/movies_hive'
TBLPROPERTIES ('skip.header.line.count' = '1');

-- Vérifier le nombre de films
SELECT COUNT(*) AS nb_films
FROM movies_db.movies_raw;

-- Afficher cinq films
SELECT title, director, release_date, original_language
FROM movies_db.movies_raw
LIMIT 5;

-- Contrôler le schéma Hive
DESCRIBE movies_db.movies_raw;

-- Quantifier les valeurs manquantes et les zéros
SELECT COUNT(CASE WHEN director IS NULL OR TRIM(director) = '' THEN 1 END) AS realisateurs_manquants,
       COUNT(CASE WHEN release_date IS NULL OR TRIM(release_date) = '' THEN 1 END) AS dates_manquantes,
       COUNT(CASE WHEN runtime IS NULL OR TRIM(runtime) = '' THEN 1 END) AS durees_manquantes,
       COUNT(CASE WHEN CAST(runtime AS DECIMAL(6,2)) = 0 THEN 1 END) AS durees_zero,
       COUNT(CASE WHEN CAST(budget AS BIGINT) = 0 THEN 1 END) AS budgets_zero,
       COUNT(CASE WHEN CAST(revenue AS BIGINT) = 0 THEN 1 END) AS revenus_zero,
       COUNT(CASE WHEN CAST(vote_count AS INT) = 0 THEN 1 END) AS films_sans_vote
FROM movies_db.movies_raw;

-- Compter les films par année de sortie
SELECT YEAR(CAST(release_date AS DATE)) AS annee, COUNT(*) AS nb_films
FROM movies_db.movies_raw
WHERE release_date <> '' AND CAST(release_date AS DATE) IS NOT NULL
GROUP BY YEAR(CAST(release_date AS DATE))
ORDER BY annee;

-- Top 10 réalisateurs par revenu total
SELECT TRIM(director) AS realisateur,
       SUM(CAST(revenue AS BIGINT)) AS revenu_total,
       COUNT(*) AS nb_films_avec_revenu
FROM movies_db.movies_raw
WHERE TRIM(director) <> '' AND CAST(revenue AS BIGINT) > 0
GROUP BY TRIM(director)
ORDER BY revenu_total DESC, realisateur
LIMIT 10;

-- Top 10 réalisateurs par note moyenne
-- Un film doit avoir 500 votes et chaque réalisateur au moins trois films admissibles.
SELECT TRIM(director) AS realisateur,
       ROUND(AVG(CAST(vote_average AS DECIMAL(4,2))), 2) AS note_moyenne,
       COUNT(*) AS nb_films_notes
FROM movies_db.movies_raw
WHERE TRIM(director) <> '' AND CAST(vote_count AS INT) >= 500
GROUP BY TRIM(director)
HAVING COUNT(*) >= 3
ORDER BY note_moyenne DESC, nb_films_notes DESC, realisateur
LIMIT 10;

-- Durée moyenne des films par langue originale
SELECT original_language AS langue,
       ROUND(AVG(CAST(runtime AS DECIMAL(6,2))), 2) AS duree_moyenne_min,
       COUNT(*) AS nb_films_avec_duree
FROM movies_db.movies_raw
WHERE TRIM(original_language) <> '' AND CAST(runtime AS DECIMAL(6,2)) > 0
GROUP BY original_language
ORDER BY nb_films_avec_duree DESC, langue;

-- Top 10 films par popularité
-- L'identifiant départage les titres identiques et les éventuels ex æquo.
SELECT CAST(id AS BIGINT) AS id, title AS film, CAST(popularity AS DECIMAL(14,6)) AS popularite
FROM movies_db.movies_raw
WHERE CAST(popularity AS DECIMAL(14,6)) IS NOT NULL
ORDER BY popularite DESC, film, id
LIMIT 10;

-- Répartition des films par langue originale
SELECT original_language AS langue, COUNT(*) AS nb_films
FROM movies_db.movies_raw
WHERE TRIM(original_language) <> ''
GROUP BY original_language
ORDER BY nb_films DESC, langue;
