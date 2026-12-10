# TP noté 1 · Movies Analytics

## Démarrer le dashboard avec le Parquet livré

Depuis `TPNOTE`, exécuter les commandes suivantes. Le dossier `data/movies_prepares` contient l’export produit par Spark. Docker monte `data` en lecture seule.

```bash
cd movies-streamlit
docker compose up -d --build --wait
docker compose ps
curl -f http://127.0.0.1:8501/_stcore/health
```

Ouvrir [Movies Analytics](http://127.0.0.1:8501). Le contrôle de santé retourne `ok`.

| Sélection | Films | Revenu total | Note moyenne / 10 | Durée moyenne (min) |
|---|---:|---:|---:|---:|
| Tous les films | 4 803 | 395 097 847 444 | 6,17 | 107,66 |
| Anglais | 4 505 | 389 587 217 807 | 6,14 | 107,26 |
| Anglais, 2009 | 225 | 20 958 456 507 | 6,08 | 104,19 |

## Rejouer l’analyse HDFS, Hive et Spark

La note utilise le cluster Docker existant, le réseau `hadoop-net`, HDFS `hdfs://namenode:9000` et [Zeppelin](http://127.0.0.1:8890). `preparer_hdfs.sh` vérifie les empreintes des fichiers présents et dépose les copies manquantes. La copie dédiée à Hive remplace les retours à la ligne internes de trois résumés par des espaces.

```bash
bash preparer_hdfs.sh
```

Importer `Movies-Hive-Spark.zeppelin.json` dans Zeppelin. L’interpréteur `hive` utilise le groupe JDBC avec `org.apache.hive.jdbc.HiveDriver`, un pilote compatible avec HiveServer2 3.1.3 et l’URL `jdbc:hive2://hiveserver2:10000/default`. L’interpréteur `spark` utilise la distribution Spark 3.5.5 installée dans Zeppelin, `spark.master=local[2]` et la configuration Hadoop du cluster. Le réglage `zeppelin.spark.maxResult=5000` permet d’afficher les 3 229 points du nuage.

Exécuter les paragraphes dans l’ordre. Le paragraphe Parquet écrit et relit les 4 803 films dans `/user/maria_dev/tpnote/movies_prepares`. Le dernier paragraphe vérifie les quatre indicateurs du dashboard.

## Actualiser l’export du dashboard

Après avoir rejoué le paragraphe Parquet, se placer dans `movies-streamlit`. Les commandes suivantes conservent l’export précédent à côté du nouveau dans un dossier de sauvegarde hors du volume `data`.

```bash
set -e
conteneur=namenode
hdfs_export=/user/maria_dev/tpnote/movies_prepares
staging=$(docker exec "$conteneur" mktemp -d /tmp/tpnote-parquet.XXXXXX)
copie=$(mktemp -d .parquet-nouveau.XXXXXX)
sauvegarde=$(mktemp -d .parquet-precedent.XXXXXX)
docker exec "$conteneur" hdfs dfs -test -e "$hdfs_export/_SUCCESS"
docker exec "$conteneur" hdfs dfs -get "$hdfs_export" "$staging/"
docker cp "$conteneur:$staging/movies_prepares" "$copie/"
test -r "$copie/movies_prepares/_SUCCESS"
find "$copie/movies_prepares" -name 'part-*.parquet' -print | grep .
mv data/movies_prepares "$sauvegarde/"
mv "$copie/movies_prepares" data/
docker compose restart streamlit
```

Comparer les KPI sans filtre aux résultats du dernier paragraphe Zeppelin. Les preuves Docker, HDFS et navigateur figurent dans `captures/`. Le rapport paginé explique les choix de calcul et les quatre graphiques.
