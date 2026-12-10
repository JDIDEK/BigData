import re
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

import pandas as pd
import plotly.express as px
import streamlit as st


DATASET = Path(__file__).parent / "data" / "movies_prepares"
LANGUAGES = {
    "en": "Anglais", "fr": "Français", "es": "Espagnol", "de": "Allemand",
    "zh": "Chinois", "it": "Italien", "ja": "Japonais", "hi": "Hindi",
    "ru": "Russe", "ko": "Coréen", "pt": "Portugais",
}
COLORS = ["#126F6A", "#4576B5", "#DE8651", "#8170B2", "#C2A03D", "#ACBACA"]


@st.cache_data(show_spinner=False)
def load_movies():
    # Lire l'intégralité de l'export Spark, y compris les différentes partitions Parquet.
    movies = pd.read_parquet(DATASET, engine="pyarrow")
    movies["année"] = pd.to_datetime(movies["date_sortie"]).dt.year.astype("Int64")
    return movies


def language_label(code):
    if code in LANGUAGES:
        return f"{LANGUAGES[code]} ({code})"
    return code


def display_number(value, digits=0):
    if pd.isna(value):
        return "—"
    return f"{value:,.{digits}f}".replace(",", " ").replace(".", ",")


def rounded_average(values):
    values = values.dropna()
    if values.empty:
        return None
    # Même règle décimale que ROUND dans Spark, y compris sur les demi-centimes.
    mean = sum(Decimal(str(value)) for value in values) / len(values)
    return mean.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def show_chart(figure):
    figure.update_layout(
        height=265,
        margin={"l": 8, "r": 12, "t": 12, "b": 10},
        paper_bgcolor="#F6F8FC",
        plot_bgcolor="#F6F8FC",
        font={"color": "#17283D", "size": 12},
        separators=", ",
    )
    figure.update_xaxes(gridcolor="#DCE5EF", automargin=True)
    figure.update_yaxes(gridcolor="#DCE5EF", automargin=True)
    st.plotly_chart(figure, use_container_width=True, config={"displayModeBar": False})


st.set_page_config(page_title="Movies Analytics", layout="wide")
st.markdown(
    """
    <style>
    .block-container {padding: 1.8rem clamp(1.1rem, 3vw, 3rem) 1.5rem;}
    @media (min-width: 768px) {
        [data-testid="stSidebar"][aria-expanded="true"] {
            min-width: 244px !important; max-width: 244px !important;
        }
    }
    [data-testid="stMetric"] {background: white; border: 1px solid #DCE5EF;
        border-radius: 12px; padding: 11px 12px;}
    [data-testid="stMetricValue"] {font-size: clamp(0.96rem, 1.55vw, 1.7rem);}
    h1 {letter-spacing: -0.035em;}
    </style>
    """,
    unsafe_allow_html=True,
)
st.title("Movies Analytics")
st.caption("Catalogue des films préparé par Spark et chargé depuis l’export Parquet HDFS.")

if not any(DATASET.glob("part-*.parquet")):
    st.error("L’export Parquet est absent du dossier data/movies_prepares.")
    st.stop()

movies = load_movies()
st.sidebar.header("Filtres")
languages = sorted(movies["langue"].dropna().unique(), key=language_label)
language = st.sidebar.selectbox("Langue originale", ["Toutes", *languages], format_func=language_label)
years = sorted(movies["année"].dropna().astype(int).unique(), reverse=True)
year = st.sidebar.selectbox("Année de sortie", ["Toutes", *years])
st.sidebar.caption("La sélection s’applique aux quatre indicateurs et aux quatre graphiques.")

selection = movies
if language != "Toutes":
    selection = selection.loc[selection["langue"].eq(language)]
if year != "Toutes":
    selection = selection.loc[selection["année"].eq(year)]

if selection.empty:
    st.info("Aucun film pour ce filtre. Choisis une autre année ou une autre langue.")
    st.stop()

rated = selection.loc[selection["nb_votes"].gt(0) & selection["note"].between(0, 10)]
positive_revenues = selection.loc[selection["revenu"].gt(0), "revenu"]
positive_runtimes = selection.loc[selection["duree_min"].gt(0), "duree_min"]
kpi_films, kpi_revenue, kpi_rating, kpi_runtime = st.columns(4)
kpi_films.metric("Films", display_number(len(selection)))
kpi_revenue.metric("Revenu total", display_number(positive_revenues.sum()))
kpi_rating.metric("Note moy. / 10", display_number(rounded_average(rated["note"]), 2))
kpi_runtime.metric("Durée moy. (min)", display_number(rounded_average(positive_runtimes), 2))
st.caption("Revenus et durées strictement positifs · Notes des films ayant au moins un vote · Montants dans l’unité du CSV")

directors_panel, years_panel = st.columns(2)
languages_panel, budget_panel = st.columns(2)

with directors_panel:
    st.subheader("Réalisateurs les mieux notés")
    st.caption("Au moins 500 votes par film et 3 films admissibles par réalisateur.")
    eligible = rated.loc[rated["nb_votes"].ge(500)].dropna(subset=["realisateur"])
    directors = eligible.groupby("realisateur", as_index=False).agg(
        note_moyenne=("note", rounded_average), nb_films=("note", "size"),
    )
    directors = directors.loc[directors["nb_films"].ge(3)].sort_values(
        ["note_moyenne", "nb_films", "realisateur"], ascending=[False, False, True],
    ).head(10)
    if directors.empty:
        st.info("Aucun réalisateur n’atteint les deux seuils pour cette sélection.")
    else:
        directors["note_moyenne"] = directors["note_moyenne"].astype(float)
        # Décoder les séquences textuelles du CSV pour l'affichage, après l'agrégation.
        directors["realisateur"] = directors["realisateur"].str.replace(
            r"\\u([0-9A-Fa-f]{4})", lambda match: chr(int(match.group(1), 16)), regex=True,
        )
        figure = px.bar(
            directors.iloc[::-1], y="realisateur", x="note_moyenne", orientation="h",
            hover_data={"nb_films": True}, color_discrete_sequence=[COLORS[0]],
            labels={"realisateur": "Réalisateur", "note_moyenne": "Note moyenne / 10", "nb_films": "Films"},
        )
        figure.update_xaxes(range=[0, 10])
        show_chart(figure)

with years_panel:
    st.subheader("Films par année de sortie")
    dated = selection.dropna(subset=["année"])
    by_year = dated.groupby("année").size().reset_index(name="Films")
    st.caption(f"{display_number(len(dated))} films avec une année de sortie renseignée.")
    if by_year.empty:
        st.info("Aucune date de sortie renseignée pour cette sélection.")
    else:
        figure = px.line(by_year, x="année", y="Films", markers=True,
                         labels={"année": "Année"}, color_discrete_sequence=[COLORS[1]])
        figure.update_traces(marker={"size": 4}, line={"width": 2.4})
        figure.update_yaxes(rangemode="tozero")
        show_chart(figure)

with languages_panel:
    st.subheader("Langues originales")
    by_language = selection.groupby("langue").size().reset_index(name="Films")
    by_language = by_language.sort_values(["Films", "langue"], ascending=[False, True])
    pie = by_language.head(5).copy()
    if len(by_language) > 5:
        pie.loc[len(by_language)] = ["Autres", by_language.iloc[5:]["Films"].sum()]
    pie["Langue"] = pie["langue"].map(language_label)
    st.caption("Les cinq premières langues et les autres langues regroupées.")
    if pie.empty:
        st.info("Aucune langue renseignée pour cette sélection.")
    else:
        figure = px.pie(pie, names="Langue", values="Films", hole=0.54, color_discrete_sequence=COLORS)
        figure.update_traces(sort=False, textinfo="percent", textposition="inside")
        figure.update_layout(uniformtext_minsize=11, uniformtext_mode="hide")
        show_chart(figure)

with budget_panel:
    st.subheader("Budget et revenu par film")
    points = selection.loc[selection["budget"].gt(0) & selection["revenu"].gt(0)].copy()
    if points.empty:
        st.info("Aucun film avec un budget et un revenu positifs pour cette sélection.")
    else:
        points["Budget (millions)"] = points["budget"] / 1_000_000
        points["Revenu (millions)"] = points["revenu"] / 1_000_000
        correlation = points["budget"].corr(points["revenu"]) if len(points) > 1 else None
        correlation_text = f" · Pearson r = {display_number(correlation, 3)}" if pd.notna(correlation) else ""
        st.caption(f"{display_number(len(points))} films avec deux montants positifs{correlation_text}.")
        figure = px.scatter(
            points, x="Budget (millions)", y="Revenu (millions)", hover_name="title",
            render_mode="svg", color_discrete_sequence=[COLORS[0]],
        )
        figure.update_traces(marker={"size": 5, "opacity": 0.53})
        show_chart(figure)
