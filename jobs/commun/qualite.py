"""Contrôles Great Expectations à l'entrée de Silver, et mise en quarantaine."""
import great_expectations as gx
import great_expectations.expectations as gxe
from pyspark.sql import functions as F

# Règles appliquées ligne par ligne : une ligne qui en viole une part en quarantaine.
REGLES = {
    "cle_absente": "troncon_id IS NULL OR horodatage IS NULL",
    "vitesse_absente": "vitesse_kmh IS NULL",
    "vitesse_hors_bornes": "vitesse_kmh < 0 OR vitesse_kmh > 160",
    "debit_hors_bornes": "debit_vh_h IS NULL OR debit_vh_h < 0 OR debit_vh_h > 12000",
    "occupation_hors_bornes": "occupation_pct < 0 OR occupation_pct > 100",
    "date_future": "horodatage > current_timestamp() + INTERVAL 5 MINUTES",
}


class ControleMesures:
    """Suite appliquée à chaque micro-lot. Les seuils `mostly` tolèrent les
    défauts isolés, isolés en quarantaine ; au-delà, le lot est en échec."""

    def __init__(self):
        ctx = gx.get_context(mode="ephemeral")
        ctx.variables.progress_bars = {"globally": False}
        lot = (ctx.data_sources.add_spark("spark").add_dataframe_asset("mesures")
               .add_batch_definition_whole_dataframe("lot"))
        suite = ctx.suites.add(gx.ExpectationSuite(name="silver_mesures", expectations=[
            gxe.ExpectColumnValuesToNotBeNull(column="troncon_id"),
            gxe.ExpectColumnValuesToNotBeNull(column="horodatage"),
            gxe.ExpectColumnValuesToMatchRegex(column="troncon_id", regex=r"^T\d{3}$"),
            gxe.ExpectColumnValuesToNotBeNull(column="vitesse_kmh", mostly=0.95),
            gxe.ExpectColumnValuesToBeBetween(column="vitesse_kmh", min_value=0, max_value=160, mostly=0.95),
            gxe.ExpectColumnValuesToBeBetween(column="debit_vh_h", min_value=0, max_value=12000, mostly=0.95),
            gxe.ExpectColumnValuesToBeBetween(column="occupation_pct", min_value=0, max_value=100, mostly=0.99),
        ]))
        self.validation = ctx.validation_definitions.add(
            gx.ValidationDefinition(name="entree_silver", data=lot, suite=suite))

    def valide(self, df):
        res = self.validation.run(batch_parameters={"dataframe": df})
        lignes = [(r.expectation_config.type, r.expectation_config.kwargs.get("column"), bool(r.success),
                   int(r.result.get("element_count") or 0), int(r.result.get("unexpected_count") or 0))
                  for r in res.results]
        return bool(res.success), lignes


def separe(df):
    """Retourne (lignes valides, lignes rejetées avec leurs motifs)."""
    motifs = F.array_compact(F.array(*[F.when(F.expr(r), F.lit(n)) for n, r in REGLES.items()]))
    d = df.withColumn("motifs", motifs)
    return d.filter(F.size("motifs") == 0).drop("motifs"), d.filter(F.size("motifs") > 0)
