"""De la prédiction à la décision : qui traiter en premier, et comment.

Ces règles sont volontairement simples et lisibles. Elles illustrent l'usage du modèle ;
un gestionnaire de trafic devrait les valider avant un usage réel.
"""
from pyspark.sql import functions as F


def ajoute_decision(df):
    deja = F.col("niveau") == "congestionné"
    prevue = F.coalesce("congestion_prevue_30min", F.lit(False))
    bascule = prevue & ~deja        # roule encore, mais va saturer : c'est là qu'on peut agir
    action = (F.when((F.col("gravite_incident") >= 2) & (deja | prevue), "Envoyer une équipe d'intervention")
              .when(bascule & (F.col("type_route") == "autoroute"), "Abaisser la vitesse limite")
              .when(bascule, "Allonger les feux verts")
              .when(deja & prevue, "Proposer une déviation")
              .when(deja, "Surveiller : retour à la normale prévu")
              .otherwise("Rien à faire"))
    # Véhicules attendus en 30 min (débit horaire / 2), pondérés par le risque
    exposes = F.round(F.coalesce("probabilite_congestion_30min", F.lit(0.0)) * F.col("debit_vh_h") / 2)
    return (df.withColumn("bascule_prevue", bascule).withColumn("vehicules_exposes", exposes)
              .withColumn("action_conseillee", action))
