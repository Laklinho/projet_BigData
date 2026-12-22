"""Publication des tables Gold dans PostgreSQL pour Superset et Grafana."""
import os

import psycopg2
from psycopg2.extras import execute_values

HOTE = os.environ.get("PGHOST", "postgres")


def connexion():
    return psycopg2.connect(host=HOTE, dbname="service", user="pipeline",
                            password=os.environ["PIPELINE_PASSWORD"])


def publie(df, nom):
    """Remplace le contenu d'une table du schéma gold."""
    (df.write.format("jdbc").mode("overwrite")
       .option("url", f"jdbc:postgresql://{HOTE}/service")
       .option("driver", "org.postgresql.Driver")
       .option("user", "pipeline").option("password", os.environ["PIPELINE_PASSWORD"])
       .option("dbtable", f"gold.{nom}").option("truncate", "true")
       .option("batchsize", "5000").save())


DDL_TEMPS_REEL = """
CREATE TABLE IF NOT EXISTS gold.trafic_temps_reel (
  troncon_id text, horodatage timestamptz, nom text, arrondissement text, type_route text,
  latitude double precision, longitude double precision, vitesse_kmh double precision,
  debit_vh_h double precision, taux_vitesse double precision, niveau text,
  gravite_incident int, probabilite_congestion_30min double precision,
  congestion_prevue_30min boolean, modele text,
  PRIMARY KEY (troncon_id, horodatage))"""


def upsert_temps_reel(lignes, colonnes, retention_h=48):
    """Écriture idempotente : rejouer un micro-lot ne crée pas de doublon."""
    maj = ",".join(f"{c}=EXCLUDED.{c}" for c in colonnes if c not in ("troncon_id", "horodatage"))
    with connexion() as cnx, cnx.cursor() as cur:
        cur.execute(DDL_TEMPS_REEL)
        execute_values(cur, f"INSERT INTO gold.trafic_temps_reel ({','.join(colonnes)}) VALUES %s "
                            f"ON CONFLICT (troncon_id, horodatage) DO UPDATE SET {maj}", lignes)
        cur.execute("DELETE FROM gold.trafic_temps_reel WHERE horodatage < now() - %s * interval '1 hour'",
                    (retention_h,))
    cnx.close()
