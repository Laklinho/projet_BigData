"""Crée dans Superset la connexion, les jeux de données, les graphiques et le tableau de bord.

Sans effet si le tableau de bord existe déjà.
"""
import json
import os
import time

import requests

URL = os.environ.get("SUPERSET_URL", "http://superset:8088")
s = requests.Session()


def appel(methode, chemin, **k):
    r = s.request(methode, f"{URL}/api/v1/{chemin}", timeout=60, **k)
    if not r.ok:
        raise SystemExit(f"{methode} {chemin} : {r.status_code} {r.text[:400]}")
    return r.json()


def connecte():
    j = appel("POST", "security/login", json={"username": "admin", "provider": "db", "refresh": False,
                                               "password": os.environ["SUPERSET_ADMIN_PASSWORD"]})
    s.headers["Authorization"] = "Bearer " + j["access_token"]
    s.headers["X-CSRFToken"] = appel("GET", "security/csrf_token/")["result"]
    s.headers["Referer"] = URL


JOURS = "trim(to_char(jour_local, 'YYYY-MM-DD'))"
# id_regroupement : bits jour=8, heure=4, arrondissement=2, type=1 (bit à 1 = dimension agrégée)
JEUX = {
    "cube_total": "SELECT * FROM gold.cube_trafic WHERE id_regroupement = 15",
    "cube_jour_heure": f"SELECT {JOURS} AS jour, lpad(heure::text, 2, '0') || ' h' AS heure_txt, pct_congestion "
                       "FROM gold.cube_trafic WHERE id_regroupement = 3",
    "cube_arrondissement": "SELECT * FROM gold.cube_trafic WHERE id_regroupement = 13",
    "cube_heure_type": "SELECT heure, type_route, taux_vitesse_moyen, pct_congestion FROM gold.cube_trafic "
                       "WHERE id_regroupement = 10",
    "classement": "SELECT * FROM gold.classement_troncons",
    "incidents_type": "SELECT * FROM gold.incidents",
    "etat_actuel": "SELECT * FROM gold.etat_actuel",
    "actions": "SELECT nom, niveau, round((100 * probabilite_congestion_30min)::numeric) AS risque_pct, vehicules_exposes, "
               "action_conseillee, rank() OVER (ORDER BY bascule_prevue DESC, vehicules_exposes DESC) AS priorite "
               "FROM gold.etat_actuel WHERE action_conseillee <> 'Rien à faire'",
    "familles": "SELECT * FROM gold.profils_troncons",
    "fiabilite": "SELECT * FROM gold.suivi_predictions",
    "catalogue": "SELECT * FROM gold.catalogue_tables",
}


# Superset déduit les colonnes de la première ligne : un jeu encore vide (la nuit, ou avant
# 30 min de recul) n'en aurait aucune et son graphique resterait en erreur. On les déclare.
COLONNES_SI_VIDE = {
    "actions": {"nom": "TEXT", "niveau": "TEXT", "risque_pct": "NUMERIC", "vehicules_exposes": "DOUBLE PRECISION",
                "action_conseillee": "TEXT", "priorite": "BIGINT"},
    "fiabilite": {"jour_local": "DATE", "modele": "TEXT", "nb_predictions": "BIGINT", "exactitude": "DOUBLE PRECISION",
                  "precision": "DOUBLE PRECISION", "rappel": "DOUBLE PRECISION"},
}


def complete_colonnes(jeu_id, nom):
    if nom not in COLONNES_SI_VIDE or appel("GET", f"dataset/{jeu_id}")["result"]["columns"]:
        return
    appel("PUT", f"dataset/{jeu_id}", json={"columns": [
        {"column_name": c, "type": t, "is_dttm": t == "DATE", "groupby": True, "filterable": True,
         "verbose_name": LIBELLES.get(c)} for c, t in COLONNES_SI_VIDE[nom].items()]})
    print("Colonnes déclarées :", nom)


def metrique(sql, nom):
    return {"expressionType": "SQL", "sqlExpression": sql, "label": nom, "optionName": "m_" + nom}


def barres(axe, m):
    return {"viz_type": "echarts_timeseries_bar", "x_axis": axe, "metrics": [m], "groupby": [],
            "orientation": "horizontal", "x_axis_sort": m["label"], "x_axis_sort_asc": True, "row_limit": 20,
            "show_legend": False, "color_scheme": "trafic", "y_axis_format": ".1f", "rich_tooltip": True,
            "show_value": True, "truncateYAxis": False}


def tableau(colonnes, tri, lignes):
    return {"viz_type": "table", "show_cell_bars": False, "query_mode": "raw", "all_columns": colonnes,
            "order_by_cols": [json.dumps([tri, True])], "row_limit": lignes, "table_timestamp_format": "%d/%m/%Y %H:%M"}


def chiffre(m, fmt, sous_titre):
    return {"viz_type": "big_number_total", "metric": m, "y_axis_format": fmt, "subheader": sous_titre,
            "header_font_size": 0.4, "subheader_font_size": 0.15}


# titre, jeu, configuration, largeur (sur 12), hauteur
GRAPHIQUES = [
    [("Temps passé en congestion (%)", "cube_total",
      chiffre(metrique("MAX(pct_congestion)", "Congestion"), ".1f", "% des mesures, toutes périodes"), 3, 22),
     ("Retard moyen", "cube_total",
      chiffre(metrique("MAX(retard_moyen_min_par_km)", "Retard"), ".2f", "minutes perdues par km"), 3, 22),
     ("Congestionnés maintenant", "etat_actuel",
      chiffre(metrique("SUM(CASE WHEN niveau = 'congestionné' THEN 1 ELSE 0 END)", "Maintenant"), "d",
              "sur 60 tronçons"), 3, 22),
     ("Vont basculer dans 30 min", "etat_actuel",
      chiffre(metrique("SUM(CASE WHEN bascule_prevue THEN 1 ELSE 0 END)", "Bascules"), "d",
              "fluides maintenant, saturés bientôt"), 3, 22)],
    [("Où agir en premier", "actions",
      tableau(["priorite", "nom", "niveau", "risque_pct", "vehicules_exposes", "action_conseillee"], "priorite", 10), 8, 50),
     ("Familles de tronçons (KMeans)", "familles",
      barres("profil", metrique("COUNT(*)", "Tronçons")) | {"y_axis_format": "d"}, 4, 50)],
    [("Quand le réseau sature : congestion par jour et heure (%)", "cube_jour_heure",
      {"viz_type": "heatmap_v2", "x_axis": "heure_txt", "groupby": "jour",
       "metric": metrique("MAX(pct_congestion)", "Congestion"), "linear_color_scheme": "trafic_bleu",
       "sort_x_axis": "alpha_asc", "sort_y_axis": "alpha_desc", "normalize_across": "heatmap",
       "legend_type": "continuous", "show_legend": True, "show_values": False, "value_bounds": [None, None],
       "y_axis_format": ".0f", "row_limit": 10000, "xscale_interval": -1, "yscale_interval": -1,
       "left_margin": "auto", "bottom_margin": "auto"}, 12, 50)],
    [("Congestion par arrondissement (%)", "cube_arrondissement",
      barres("arrondissement", metrique("MAX(pct_congestion)", "Congestion")), 6, 50),
     ("Vitesse / vitesse libre selon l'heure et le type de route", "cube_heure_type",
      {"viz_type": "echarts_timeseries_line", "x_axis": "heure", "groupby": ["type_route"],
       "metrics": [metrique("MAX(taux_vitesse_moyen)", "Taux")], "x_axis_sort_asc": True, "row_limit": 1000,
       "color_scheme": "trafic", "show_legend": True, "legendOrientation": "top", "y_axis_format": ".0%",
       "rich_tooltip": True, "x_axis_title": "Heure locale", "x_axis_title_margin": 30, "truncateYAxis": True,
       "y_axis_bounds": [None, 1], "xAxisForceCategorical": True}, 6, 50)],
    [("Tronçons à traiter en priorité", "classement",
      {"viz_type": "table", "show_cell_bars": False, "query_mode": "raw", "all_columns": ["rang", "nom", "pct_congestion",
       "pct_congestion_pointe", "vitesse_moyenne_kmh", "retard_moyen_min_par_km"],
       "order_by_cols": ["[\"rang\", true]"], "row_limit": 15, "table_timestamp_format": "smart_date",
       "column_config": {c: {"d3NumberFormat": ".1f"} for c in ("pct_congestion", "pct_congestion_pointe",
                                                                  "vitesse_moyenne_kmh")}
       | {"retard_moyen_min_par_km": {"d3NumberFormat": ".2f"}}}, 8, 62),
     ("Incidents par type", "incidents_type",
      barres("type_incident", metrique("COUNT(*)", "Incidents")) | {"y_axis_format": "d"}, 4, 62)],
    [("Le modèle avait-il raison ? (vérifié 30 min après)", "fiabilite",
      tableau(["jour_local", "modele", "nb_predictions", "exactitude", "precision", "rappel"], "jour_local", 20)
      | {"table_timestamp_format": "%d/%m/%Y", "column_config": {c: {"d3NumberFormat": ".0%"} for c in
                                                                 ("exactitude", "precision", "rappel")}}, 12, 30)],
    [("Catalogue des données", "catalogue",
      tableau(["nom", "description", "proprietaire", "sensibilite", "conservation", "nb_lignes", "modifiee_le"], "nom", 50),
      12, 55)],
]

LIBELLES = {"rang": "Rang", "nom": "Nom", "pct_congestion": "Congestion (%)",
            "pct_congestion_pointe": "En pointe (%)", "vitesse_moyenne_kmh": "Vitesse (km/h)",
            "retard_moyen_min_par_km": "Retard (min/km)", "description": "Description",
            "proprietaire": "Propriétaire", "sensibilite": "Sensibilité", "conservation": "Conservation",
            "nb_lignes": "Lignes", "modifiee_le": "Modifiée le", "priorite": "Priorité", "niveau": "Maintenant",
            "risque_pct": "Risque (%)", "vehicules_exposes": "Véhicules exposés", "action_conseillee": "Action conseillée",
            "jour_local": "Jour", "modele": "Modèle", "nb_predictions": "Prédictions vérifiées",
            "exactitude": "Exactitude", "precision": "Précision", "rappel": "Rappel"}


def principal():
    connecte()
    existants = appel("GET", "dashboard/")["result"]
    if any(d["slug"] == "trafic" for d in existants):
        for d in appel("GET", "dataset/?q=(page_size:100)")["result"]:
            complete_colonnes(d["id"], d["table_name"])
        print("Tableau de bord déjà présent.")
        return
    bases = {d["database_name"]: d["id"] for d in appel("GET", "database/")["result"]}
    base = bases.get("Couche Gold") or appel("POST", "database/", json={
        "database_name": "Couche Gold", "expose_in_sqllab": True,
        "sqlalchemy_uri": f"postgresql+psycopg2://bi:{os.environ['BI_PASSWORD']}@postgres/service"})["id"]
    connus = {d["table_name"]: d["id"] for d in appel("GET", "dataset/?q=(page_size:100)")["result"]}
    jeux = {}
    for nom, sql in JEUX.items():
        jeux[nom] = connus.get(nom) or appel("POST", "dataset/", json={
            "database": base, "schema": "gold", "table_name": nom, "sql": sql})["id"]
        complete_colonnes(jeux[nom], nom)
        cols = appel("GET", f"dataset/{jeux[nom]}")["result"]["columns"]
        garde = ("id", "column_name", "type", "is_dttm", "groupby", "filterable", "expression", "description",
                 "is_active", "python_date_format", "uuid", "extra", "advanced_data_type")
        appel("PUT", f"dataset/{jeux[nom]}", json={"columns": [
            {k: v for k, v in c.items() if k in garde} | {"verbose_name": LIBELLES.get(c["column_name"])}
            for c in cols]})

    tb = appel("POST", "dashboard/", json={"dashboard_title": "Trafic de Casablanca - pilotage", "slug": "trafic",
                                            "published": True})["id"]
    pos = {"DASHBOARD_VERSION_KEY": "v2", "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
           "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
           "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": "Trafic de Casablanca - pilotage"}}}
    for i, rang in enumerate(GRAPHIQUES):
        ligne = f"ROW-{i}"
        pos["GRID_ID"]["children"].append(ligne)
        pos[ligne] = {"type": "ROW", "id": ligne, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                      "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for j, (titre, jeu, conf, largeur, hauteur) in enumerate(rang):
            params = conf | {"datasource": f"{jeux[jeu]}__table", "adhoc_filters": [], "time_range": "No filter"}
            g = appel("POST", "chart/", json={"slice_name": titre, "viz_type": conf["viz_type"],
                                               "datasource_id": jeux[jeu], "datasource_type": "table",
                                               "params": json.dumps(params), "dashboards": [tb]})["id"]
            cle = f"CHART-{i}-{j}"
            pos[ligne]["children"].append(cle)
            pos[cle] = {"type": "CHART", "id": cle, "children": [], "parents": ["ROOT_ID", "GRID_ID", ligne],
                        "meta": {"chartId": g, "width": largeur, "height": hauteur, "sliceName": titre}}
    appel("PUT", f"dashboard/{tb}", json={"position_json": json.dumps(pos),
                                           "json_metadata": json.dumps({"refresh_frequency": 60})})
    print("Tableau de bord créé : /superset/dashboard/trafic/")


if __name__ == "__main__":
    principal()
