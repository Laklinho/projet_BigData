"""Catalogue de métadonnées : confronte catalogue.yml aux tables réelles et le publie."""
import yaml
from delta.tables import DeltaTable
from pyspark.sql import functions as F

from commun import config, service
from commun.session import session


def principal():
    s, v = session("catalogue"), config.version_active()
    doc = yaml.safe_load(open("/opt/projet/gouvernance/catalogue.yml", encoding="utf-8"))
    tables, colonnes, manquantes = [], [], []
    for nom, t in doc["tables"].items():
        chemin = config.table(*nom.split("."), v)
        if not DeltaTable.isDeltaTable(s, chemin):
            print("Absente :", nom)
            continue
        dt = DeltaTable.forPath(s, chemin)
        d, h = dt.detail().first(), dt.history(1).first()
        df = dt.toDF()
        tables.append((nom, t["description"], t["proprietaire"], t["sensibilite"], t["source"], t["conservation"],
                       v, df.count(), d["numFiles"], round(d["sizeInBytes"] / 1e6, 2), h["version"], h["timestamp"]))
        for c in df.schema:
            texte = t["colonnes"].get(c.name) or doc["colonnes_communes"].get(c.name)
            colonnes.append((nom, c.name, c.dataType.simpleString(), texte))
            if not texte:
                manquantes.append(f"{nom}.{c.name}")
    dft = s.createDataFrame(tables, "nom string, description string, proprietaire string, sensibilite string, "
                            "source string, conservation string, version_logique string, nb_lignes bigint, "
                            "nb_fichiers bigint, taille_mo double, version_delta bigint, modifiee_le timestamp")
    dfc = s.createDataFrame(colonnes, "nom_table string, colonne string, type string, description string")
    for df, nom in ((dft, "catalogue_tables"), (dfc, "catalogue_colonnes")):
        df.coalesce(1).write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(
            config.table("gouvernance", nom, v))
        service.publie(df, nom)
    dft.select("nom", "sensibilite", "nb_lignes", "taille_mo").orderBy(F.col("nom")).show(50, False)
    if manquantes:
        raise SystemExit("Colonnes non documentées : " + ", ".join(manquantes))


if __name__ == "__main__":
    principal()
