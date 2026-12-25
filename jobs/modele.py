"""Prédiction de la congestion à 30 minutes avec Spark MLlib, suivie dans MLflow.

  1. préparer les données et les découper dans le temps (60 % / 20 % / 20 %)
  2. entraîner chaque candidat : un Pipeline complet, avec une petite grille de réglages
  3. garder le meilleur sur la validation, puis le mesurer une fois sur le test
  4. le promouvoir seulement s'il bat les deux références simples et le champion actuel
"""
import os
import shutil
from datetime import datetime, timedelta, timezone

import mlflow
import mlflow.spark
from mlflow.tracking import MlflowClient
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import GBTClassifier, LogisticRegression
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, SQLTransformer, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.tuning import ParamGridBuilder
from pyspark.sql import functions as F

from commun import config, features
from commun.etapes_ml import Calendrier, ProfilHabituel
from commun.session import session

NOM_MODELE = "congestion_30min"
PAS_MIN = 5          # une ligne d'apprentissage toutes les 5 minutes par tronçon
COLONNES = ["troncon_id", "horodatage", "type_route", "label", "taux_futur"] + features.MESUREES


# ---------------------------------------------------------------- 1. Données
def prepare(spark, version):
    def silver(nom):
        return spark.read.format("delta").load(config.table("silver", nom, version))
    debut, fin = silver("mesures").agg(F.min("horodatage"), F.max("horodatage")).first()
    duree = fin - debut
    if duree < timedelta(days=3):
        raise SystemExit("Moins de 3 jours d'historique : entraînement impossible.")
    tout = features.enrichit(silver("mesures"), silver("troncons"), silver("meteo"), silver("incidents"))
    lignes = (features.ajoute_cible(tout, version).filter(F.minute("horodatage") % PAS_MIN == 0)
              .select(*COLONNES).persist())
    # Découpage temporel : mélanger passé et futur donnerait un score trop beau.
    # Trou de 35 min avant chaque frontière, car la cible regarde 32 min en avant.
    t1, t2, trou = debut + duree * 0.6, debut + duree * 0.8, timedelta(minutes=35)
    quand = F.col("horodatage")
    entrainement = lignes.filter(quand < F.lit(t1 - trou))
    validation = lignes.filter((quand >= F.lit(t1)) & (quand < F.lit(t2 - trou)))
    test = lignes.filter(quand >= F.lit(t2))
    return entrainement, validation, test


# ---------------------------------------------------------------- 2. Pipeline
def pipeline(classifieur, chemin_profil):
    return Pipeline(stages=[
        Calendrier(),                                                            # Transformer maison
        ProfilHabituel(chemin_profil),                                           # Estimator maison
        SQLTransformer(statement="SELECT *, taux_moy5 - profil_cible AS ecart_profil FROM __THIS__"),
        StringIndexer(inputCol="type_route", outputCol="type_idx", handleInvalid="keep"),
        OneHotEncoder(inputCol="type_idx", outputCol="type_vec"),
        VectorAssembler(inputCols=features.NUMERIQUES + ["type_vec"], outputCol="brutes"),
        StandardScaler(inputCol="brutes", outputCol="features"),
        classifieur])


def candidats():
    """Nom -> (algorithme, grille de réglages). CrossValidator mélangerait les dates :
    on garde sa grille, mais on évalue nous-mêmes sur la période de validation."""
    lr = LogisticRegression(maxIter=50)
    gbt = GBTClassifier(maxIter=40, stepSize=0.15, subsamplingRate=0.8, seed=42)
    return {"regression_logistique": (lr, ParamGridBuilder().addGrid(lr.regParam, [0.001, 0.01]).build()),
            "gradient_boosting": (gbt, ParamGridBuilder().addGrid(gbt.maxDepth, [3, 5]).build())}


# ---------------------------------------------------------------- 3. Évaluation
def scores(df, prevu):
    """Précision, rappel et F1, calculés par Spark à partir de la matrice de confusion."""
    reel = F.col("label") == 1
    vp, fp, fn = df.select(*[F.sum(c.cast("int")) for c in (reel & prevu, ~reel & prevu, reel & ~prevu)]).first()
    p, r = (vp or 0) / max((vp or 0) + (fp or 0), 1), (vp or 0) / max((vp or 0) + (fn or 0), 1)
    return {"precision": p, "rappel": r, "f1": 2 * p * r / max(p + r, 1e-9)}


def predit(modele, df):
    return modele.transform(df).withColumn("proba", vector_to_array("probability")[1])


def meilleur_seuil(pred):
    """Seuil de probabilité qui donne le meilleur F1 (sur la validation, jamais sur le test)."""
    pred = pred.select("label", "proba").persist()
    essais = {s / 100: scores(pred, F.col("proba") >= s / 100)["f1"] for s in range(10, 75, 5)}
    pred.unpersist()
    return max(essais, key=essais.get)


def evalue(modele, df, seuil, seuil_congestion):
    p = predit(modele, df).persist()
    m = scores(p, F.col("proba") >= seuil)
    m["auc_pr"] = BinaryClassificationEvaluator(metricName="areaUnderPR").evaluate(p)
    # Les cas vraiment utiles : ça roule maintenant, est-ce que ça va saturer ?
    fluides = p.filter(F.col("taux_moy5") >= seuil_congestion)
    m |= {f"bascule_{k}": v for k, v in scores(fluides, F.col("proba") >= seuil).items()}
    p.unpersist()
    return m


def references(modele, df, seuil_congestion):
    """Deux règles sans apprentissage, que le modèle doit battre pour être utile."""
    p = modele.transform(df).persist()
    r = {"persistance": scores(p, F.col("taux_moy5") < seuil_congestion),       # « comme maintenant »
         "profil_habituel": scores(p, F.col("profil_cible") < seuil_congestion)}  # « comme d'habitude »
    p.unpersist()
    return r


# ---------------------------------------------------------------- 4. Promotion
def promeut(spark, modele, infos):
    # MLflow tente d'abord une écriture directe, impossible via HTTP, puis passe
    # par un dossier temporaire : on masque la trace Java de ce premier essai.
    spark.sparkContext.setLogLevel("OFF")
    info = mlflow.spark.log_model(modele, "modele", registered_model_name=NOM_MODELE,
                                  pip_requirements=["pyspark==3.5.7"], dfs_tmpdir="/tmp/mlflow")
    spark.sparkContext.setLogLevel("ERROR")
    MlflowClient().set_registered_model_alias(NOM_MODELE, "champion", info.registered_model_version)
    modele.write().overwrite().save(infos["chemin"] + "/modele")
    config.ecrit_champion(infos)        # le flux le voit et recharge le modèle
    dossier = f"{config.LAKE}/modeles"
    for vieux in sorted(d for d in os.listdir(dossier) if os.path.isdir(f"{dossier}/{d}"))[:-3]:
        shutil.rmtree(f"{dossier}/{vieux}")


def arrondi(m):
    return {k: round(v, 3) for k, v in m.items()}


def principal():
    spark, version = session("entrainement"), config.version_active()
    entrainement, validation, test = prepare(spark, version)
    seuil_congestion = features.seuils(version)[0]
    ident = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    chemin = f"{config.LAKE}/modeles/{ident}"
    mlflow.set_experiment("congestion_trafic_casablanca")
    with mlflow.start_run(run_name=f"entrainement_{ident}") as run:
        mlflow.log_params({"version_logique": version, "horizon_min": config.HORIZON_MIN,
                           "lignes_entrainement": entrainement.count(), "lignes_test": test.count()})
        meilleur = None
        for nom, (algo, grille) in candidats().items():
            for i, reglage in enumerate(grille):
                texte = {p.name: v for p, v in reglage.items()}
                with mlflow.start_run(run_name=f"{nom}_{i}", nested=True):
                    modele = pipeline(algo, f"{chemin}/profil_{nom}_{i}").fit(entrainement, reglage)
                    seuil = meilleur_seuil(predit(modele, validation))
                    val = evalue(modele, validation, seuil, seuil_congestion)
                    mlflow.log_params({**texte, "algorithme": nom, "seuil_decision": seuil})
                    mlflow.log_metrics({f"val_{k}": v for k, v in val.items()})
                print(nom, texte, "seuil", seuil, arrondi(val), flush=True)
                if meilleur is None or val["f1"] > meilleur["f1"]:
                    meilleur = {"nom": nom, "modele": modele, "seuil": seuil, "f1": val["f1"]}

        nom, modele, seuil = meilleur["nom"], meilleur["modele"], meilleur["seuil"]
        resultat = evalue(modele, test, seuil, seuil_congestion)
        a_battre = {k: v["f1"] for k, v in references(modele, test, seuil_congestion).items()}
        actuel = config.champion()
        if actuel and actuel["version_logique"] == version:
            champion = PipelineModel.load(actuel["chemin"] + "/modele")
            a_battre["champion_actuel"] = evalue(champion, test, actuel["seuil"], seuil_congestion)["f1"]
        promu = resultat["f1"] > max(a_battre.values())

        mlflow.log_param("meilleur_modele", nom)
        mlflow.log_metrics({**{f"test_{k}": v for k, v in resultat.items()},
                            **{f"reference_{k}_f1": v for k, v in a_battre.items()}})
        if nom == "gradient_boosting":
            poids = zip(features.NUMERIQUES, map(float, modele.stages[-1].featureImportances.toArray()))
            mlflow.log_dict(dict(sorted(poids, key=lambda x: -x[1])), "importance_variables.json")
        mlflow.set_tag("promu", promu)
        print("Test", nom, arrondi(resultat), "| F1 à battre :", arrondi(a_battre), "->",
              "promu" if promu else "non promu", flush=True)
        if promu:
            promeut(spark, modele, {"id": f"{nom}_{ident}", "chemin": chemin, "seuil": seuil, "algorithme": nom,
                                    "version_logique": version, "run_mlflow": run.info.run_id, "test": resultat})
        else:
            shutil.rmtree(chemin, ignore_errors=True)


if __name__ == "__main__":
    principal()
