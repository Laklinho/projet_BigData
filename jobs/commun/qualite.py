"""Contrôles Great Expectations à l'entrée de Silver, et mise en quarantaine.

Deux niveaux : Great Expectations juge le lot entier (rapport de qualité), puis les
RÈGLES ci-dessous trient ligne par ligne (une ligne fautive part en quarantaine).
"""
import great_expectations as gx
import great_expectations.expectations as gxe
from pyspark.sql import functions as F

from .config import REGLES_EN_PLUS

TYPES_INCIDENT = ["accident", "panne", "travaux", "manifestation"]
TRONCON_INCONNU = "troncon_id IS NULL OR NOT troncon_id RLIKE '^T[0-9]{3}$'"
REGLES = {
    "mesures": {
        "troncon_inconnu": TRONCON_INCONNU,
        "date_absente": "horodatage IS NULL",
        "date_future": "horodatage > current_timestamp() + INTERVAL 5 MINUTES",
        "vitesse_absente": "vitesse_kmh IS NULL",
        "vitesse_hors_bornes": "vitesse_kmh < 0 OR vitesse_kmh > 160",
        "debit_hors_bornes": "debit_vh_h IS NULL OR debit_vh_h < 0 OR debit_vh_h > 12000",
        "occupation_hors_bornes": "occupation_pct IS NULL OR occupation_pct < 0 OR occupation_pct > 100"},
    "troncons": {
        "troncon_inconnu": TRONCON_INCONNU,
        "vitesse_libre_invalide": "vitesse_libre_kmh IS NULL OR vitesse_libre_kmh <= 0"},
    "meteo": {
        "date_absente": "horodatage IS NULL",
        "pluie_hors_bornes": "pluie_mm_h IS NULL OR pluie_mm_h < 0 OR pluie_mm_h > 200",
        "temperature_hors_bornes": "temperature_c < -10 OR temperature_c > 55"},
    "incidents": {
        "troncon_inconnu": TRONCON_INCONNU,
        "gravite_invalide": "gravite IS NULL OR gravite NOT BETWEEN 1 AND 3",
        "dates_incoherentes": "debut IS NULL OR fin < debut"},
}


def _attentes():
    """`mostly` tolère quelques défauts isolés ; au-delà, le lot est déclaré non conforme."""
    def present(c, **k):
        return gxe.ExpectColumnValuesToNotBeNull(column=c, **k)

    def entre(c, mini, maxi, **k):
        return gxe.ExpectColumnValuesToBeBetween(column=c, min_value=mini, max_value=maxi, **k)

    def troncon():
        return gxe.ExpectColumnValuesToMatchRegex(column="troncon_id", regex=r"^T\d{3}$")
    return {
        "mesures": [present("troncon_id"), troncon(), present("horodatage"), present("vitesse_kmh", mostly=0.95),
                    entre("vitesse_kmh", 0, 160, mostly=0.95), entre("debit_vh_h", 0, 12000, mostly=0.95),
                    entre("occupation_pct", 0, 100, mostly=0.99)],
        "troncons": [present("troncon_id"), troncon(), entre("vitesse_libre_kmh", 20, 130), entre("voies", 1, 6)],
        "meteo": [present("horodatage"), entre("pluie_mm_h", 0, 200), entre("temperature_c", -10, 55)],
        "incidents": [present("troncon_id"), present("debut"), entre("gravite", 1, 3),
                      gxe.ExpectColumnValuesToBeInSet(column="type_incident", value_set=TYPES_INCIDENT)],
    }


class Controles:
    """Une suite Great Expectations par table Silver."""

    def __init__(self):
        ctx = gx.get_context(mode="ephemeral")
        ctx.variables.progress_bars = {"globally": False}
        source = ctx.data_sources.add_spark("spark")
        self.validations = {}
        for table, attentes in _attentes().items():
            lot = source.add_dataframe_asset(table).add_batch_definition_whole_dataframe("lot")
            suite = ctx.suites.add(gx.ExpectationSuite(name=f"silver_{table}", expectations=attentes))
            self.validations[table] = ctx.validation_definitions.add(
                gx.ValidationDefinition(name=f"entree_{table}", data=lot, suite=suite))

    def valide(self, table, df):
        """Retourne (lot conforme ?, détail de chaque contrôle)."""
        res = self.validations[table].run(batch_parameters={"dataframe": df})
        lignes = [(r.expectation_config.type, r.expectation_config.kwargs.get("column"), bool(r.success),
                   int(r.result.get("element_count") or 0), int(r.result.get("unexpected_count") or 0))
                  for r in res.results]
        return bool(res.success), lignes


def separe(df, table="mesures", version="v1"):
    """Retourne (lignes valides, lignes rejetées avec leurs motifs)."""
    regles = dict(REGLES[table])
    if table == "mesures":
        regles.update(REGLES_EN_PLUS[version])
    motifs = F.array_compact(F.array(*[F.when(F.expr(r), F.lit(n)) for n, r in regles.items()]))
    d = df.withColumn("motifs", motifs)
    return d.filter(F.size("motifs") == 0).drop("motifs"), d.filter(F.size("motifs") > 0)
