# %% PySpark · Charger et typer le CSV des films
from pyspark.sql import SparkSession, Window, functions as F

spark = SparkSession.builder.appName("TP noté 1 Movies").getOrCreate()
# Lire les 24 champs du CSV source en conservant les résumés multilignes.
csv_schema = """
    `index` STRING, budget STRING, genres STRING, homepage STRING, id STRING,
    keywords STRING, original_language STRING, original_title STRING,
    overview STRING, popularity STRING, production_companies STRING,
    production_countries STRING, release_date STRING, revenue STRING,
    runtime STRING, spoken_languages STRING, status STRING, tagline STRING,
    title STRING, vote_average STRING, vote_count STRING, `cast` STRING,
    crew STRING, director STRING
"""
raw_movies = (
    spark.read.schema(csv_schema)
    .option("header", True)
    .option("multiLine", True)
    .option("escape", '"')
    .option("mode", "FAILFAST")
    .csv("hdfs://namenode:9000/user/maria_dev/datasets/movie_dataset.csv")
)
movies = raw_movies.select(
    F.col("id").cast("long").alias("id"),
    "title",
    F.when(F.trim("director") != "", F.trim("director")).alias("realisateur"),
    F.when(F.trim("original_language") != "", F.trim("original_language")).alias("langue"),
    F.to_date("release_date", "yyyy-MM-dd").alias("date_sortie"),
    F.col("budget").cast("long").alias("budget"),
    F.col("revenue").cast("long").alias("revenu"),
    F.col("runtime").cast("decimal(6,2)").alias("duree_min"),
    F.col("vote_average").cast("decimal(4,2)").alias("note"),
    F.col("vote_count").cast("int").alias("nb_votes"),
    F.col("popularity").cast("decimal(14,6)").alias("popularite"),
).cache()


def afficher(tableau):
    """Afficher un tableau dans Zeppelin ou un aperçu avec spark-submit."""
    if "z" in globals():
        z.show(tableau)
    else:
        tableau.show(truncate=False)


print(f"Spark {spark.version} · {movies.count():,} films".replace(",", " "))
movies.printSchema()

# %% PySpark · Nombre de films par année
films_par_annee = (
    movies.where(F.col("date_sortie").isNotNull())
    .groupBy(F.year("date_sortie").alias("annee"))
    .agg(F.count("*").alias("nb_films"))
    .orderBy("annee")
)
afficher(films_par_annee)

# %% PySpark · Top 10 réalisateurs par revenu
realisateurs_par_revenu = (
    movies.where((F.col("realisateur") != "") & (F.col("revenu") > 0))
    .groupBy("realisateur")
    .agg(F.sum("revenu").alias("revenu_total"), F.count("*").alias("nb_films_avec_revenu"))
    .orderBy(F.desc("revenu_total"), "realisateur")
    .limit(10)
)
afficher(realisateurs_par_revenu)

# %% PySpark · Top 10 réalisateurs par note
# Appliquer le même seuil de votes et de films que dans Hive.
realisateurs_par_note = (
    movies.where((F.col("realisateur") != "") & (F.col("nb_votes") >= 500))
    .groupBy("realisateur")
    .agg(F.round(F.avg("note"), 2).alias("note_moyenne"), F.count("*").alias("nb_films_notes"))
    .where(F.col("nb_films_notes") >= 3)
    .orderBy(F.desc("note_moyenne"), F.desc("nb_films_notes"), "realisateur")
    .limit(10)
)
afficher(realisateurs_par_note)

# %% PySpark · Durée moyenne par langue originale
duree_par_langue = (
    movies.where((F.col("langue") != "") & (F.col("duree_min") > 0))
    .groupBy("langue")
    .agg(
        F.round(F.avg("duree_min"), 2).alias("duree_moyenne_min"),
        F.count("*").alias("nb_films_avec_duree"),
    )
    .orderBy(F.desc("nb_films_avec_duree"), "langue")
)
afficher(duree_par_langue)

# %% PySpark · Top 10 films par popularité
films_par_popularite = (
    movies.where(F.col("popularite").isNotNull())
    .select("id", F.col("title").alias("film"), "popularite")
    .orderBy(F.desc("popularite"), "film", "id")
    .limit(10)
)
afficher(films_par_popularite)

# %% PySpark · Répartition par langue originale
films_par_langue = (
    movies.where(F.col("langue") != "")
    .groupBy("langue")
    .agg(F.count("*").alias("nb_films"))
    .orderBy(F.desc("nb_films"), "langue")
)
afficher(films_par_langue)

# %% Graphique · Principales langues originales et autres langues
rang_langue = Window.orderBy(F.desc("nb_films"), "langue")
langues_pour_graphique = (
    films_par_langue.withColumn("rang", F.row_number().over(rang_langue))
    .groupBy(F.when(F.col("rang") <= 5, F.col("langue")).otherwise("Autres").alias("langue"))
    .agg(F.sum("nb_films").alias("nb_films"))
    .orderBy((F.col("langue") == "Autres").asc(), F.desc("nb_films"), "langue")
)
afficher(langues_pour_graphique)

# %% Graphique · Budget et revenu par film (en milliers)
budget_et_revenu = (
    movies.where((F.col("budget") > 0) & (F.col("revenu") > 0))
    .orderBy("id")
    .select(
        (F.col("budget") / 1_000).alias("budget_milliers"),
        (F.col("revenu") / 1_000).alias("revenu_milliers"),
    )
)
correlation = budget_et_revenu.corr("budget_milliers", "revenu_milliers")
print(f"{budget_et_revenu.count()} films · corrélation de Pearson r = {correlation:.3f}")
print("Budget en abscisse et revenu en ordonnée, en milliers d’unités du CSV.")
afficher(budget_et_revenu)

# %% PySpark · Écrire et relire le Parquet du groupe
# Conserver le catalogue complet pour que les filtres du dashboard restent disponibles.
# Les zéros sont préservés ici et filtrés seulement par les analyses concernées.
parquet_hdfs = "hdfs://namenode:9000/user/maria_dev/tpnote/movies_prepares"
movies.write.mode("overwrite").parquet(parquet_hdfs)
movies_exportes = spark.read.parquet(parquet_hdfs)
print(parquet_hdfs)
afficher(movies_exportes.agg(
    F.count("*").alias("nb_films"),
    F.countDistinct("id").alias("ids_distincts"),
))

# %% PySpark · Vérifier les quatre indicateurs du dashboard
note_valide = F.when((F.col("nb_votes") > 0) & F.col("note").between(0, 10), F.col("note"))
afficher(movies_exportes.agg(
    F.count("*").alias("nb_films"),
    F.sum(F.when(F.col("revenu") > 0, F.col("revenu")).otherwise(0)).alias("revenu_total"),
    F.round(F.avg(note_valide), 2).alias("note_moyenne"),
    F.round(F.avg(F.when(F.col("duree_min") > 0, F.col("duree_min"))), 2).alias("duree_moyenne_min"),
))
