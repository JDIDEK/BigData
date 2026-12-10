#!/usr/bin/env bash
set -euo pipefail

tp_dir=$(cd -- "$(dirname -- "$0")" && pwd)
csv_source="$tp_dir/movies.csv"
namenode=${NAMENODE_CONTAINER:-namenode}
spark_user=${SPARK_HDFS_USER:-zeppelin}
hdfs_base=/user/maria_dev/datasets
parquet_parent=/user/maria_dev/tpnote
csv_hive=$(mktemp /tmp/tpnote-movies-hive.XXXXXX)
trap 'rm -- "$csv_hive"' EXIT

python3 - "$csv_source" "$csv_hive" <<'PY'
import csv
import re
import sys

with open(sys.argv[1], encoding="utf-8-sig", newline="") as source, open(
    sys.argv[2], "w", encoding="utf-8", newline=""
) as output:
    reader = csv.reader(source, strict=True)
    writer = csv.writer(output, escapechar="\\", quoting=csv.QUOTE_ALL, lineterminator="\n")
    for row in reader:
        # OpenCSVSerde lit une ligne à la fois. Préserver les champs et les guillemets.
        writer.writerow([re.sub(r"\r\n|\r|\n", " ", field) for field in row])
PY

docker exec "$namenode" hdfs dfs -mkdir -p "$hdfs_base/movies_hive"

verifier_ou_deposer() {
    local fichier=$1
    local destination=$2
    local empreinte_locale empreinte_hdfs

    if ! docker exec "$namenode" hdfs dfs -test -e "$destination"; then
        docker exec -i "$namenode" hdfs dfs -put - "$destination" < "$fichier"
    fi

    empreinte_locale=$(sha256sum "$fichier" | cut -d ' ' -f 1)
    empreinte_hdfs=$(docker exec "$namenode" hdfs dfs -cat "$destination" | sha256sum | cut -d ' ' -f 1)
    if [[ "$empreinte_locale" != "$empreinte_hdfs" ]]; then
        printf 'Empreinte différente pour %s. Vérifier la version du CSV avant de poursuivre.\n' "$destination" >&2
        return 1
    fi
    printf '%s  %s\n' "$empreinte_hdfs" "$destination"
}

verifier_ou_deposer "$csv_source" "$hdfs_base/movie_dataset.csv"
verifier_ou_deposer "$csv_hive" "$hdfs_base/movies_hive/movie_dataset.csv"

hive_files=$(docker exec "$namenode" hdfs dfs -ls -C "$hdfs_base/movies_hive")
if [[ "$hive_files" != "$hdfs_base/movies_hive/movie_dataset.csv" ]]; then
    printf 'Le dossier movies_hive doit contenir seulement le CSV prévu.\n' >&2
    exit 1
fi

if ! docker exec "$namenode" hdfs dfs -test -d "$parquet_parent"; then
    docker exec "$namenode" hdfs dfs -mkdir -p "$parquet_parent"
    docker exec "$namenode" hdfs dfs -chown "$spark_user" "$parquet_parent"
fi
statut=$(docker exec "$namenode" hdfs dfs -stat '%u' "$parquet_parent")
if [[ "$statut" != "$spark_user" ]]; then
    printf 'Vérifier le compte Spark et les droits HDFS sur %s. Propriétaire actuel %s.\n' "$parquet_parent" "$statut" >&2
    exit 1
fi
docker exec "$namenode" hdfs dfs -ls -d "$parquet_parent"
