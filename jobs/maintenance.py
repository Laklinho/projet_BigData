"""Maintenance du lakehouse : conservation limitée, compactage, purge des fichiers."""
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from commun import config
from commun.session import session

CONSERVATION = "current_timestamp() - INTERVAL 90 DAYS"


def principal():
    s, v = session("maintenance"), config.version_active()

    def t(couche, nom):
        return DeltaTable.forPath(s, config.table(couche, nom, v))
    # Minimisation : plus aucune trace du déclarant après 90 jours
    t("silver", "incidents").update(f"declarant_telephone IS NOT NULL AND debut < {CONSERVATION}",
                                    {"declarant_telephone": F.lit(None)})
    t("bronze", "evenements").delete(f"source = 'casa.trafic.incidents' AND kafka_le < {CONSERVATION}")
    t("silver", "quarantaine").delete(f"ingere_le < {CONSERVATION}")
    t("gold", "trafic_temps_reel").delete(f"horodatage < {CONSERVATION}")
    # Les micro-lots produisent beaucoup de petits fichiers : on les regroupe
    for couche, nom in (("bronze", "evenements"), ("silver", "mesures"), ("silver", "quarantaine"),
                        ("silver", "qualite"), ("silver", "meteo"), ("silver", "incidents"),
                        ("gold", "trafic_temps_reel")):
        m = t(couche, nom).optimize().executeCompaction().select("metrics.numFilesRemoved", "metrics.numFilesAdded").first()
        t(couche, nom).vacuum(168)
        print(f"{couche}.{nom} : {m[0]} fichiers regroupés en {m[1]}")


if __name__ == "__main__":
    principal()
