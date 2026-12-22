"""Prédiction de la congestion à 30 minutes avec Spark MLlib, suivie dans MLflow.

Découpage temporel : 60 % entraînement, 20 % validation (choix du seuil et du
modèle), 20 % test. Le meilleur modèle n'est promu que s'il fait mieux que la
persistance (« dans 30 min, ce sera comme maintenant ») et que le champion.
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
from pyspark.ml.feature import OneHotEncoder, StandardScaler, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from commun import config, features
from commun.session import session

NOM_MODELE = "congestion_30min"
PAS_MIN = 5          # une ligne d'apprentissage toutes les 5 minutes par tronçon
COLS = ["troncon_id", "horodatage", "type_route", "label"] + features.NUMERIQUES


def prepare(spark, version):
    def silver(n):
        return spark.read.format("delta").load(config.table("silver", n, version))
    tout = features.enrichit(silver("mesures"), silver("troncons"), silver("meteo"), silver("incidents"))
    bornes = silver("mesures").agg(F.min("horodatage"), F.max("horodatage")).first()
    duree = bornes[1] - bornes[0]
    if duree < timedelta(days=3):
        raise SystemExit("Moins de 3 jours d'historique : entraînement impossible.")
    t1, t2 = bornes[0] + duree * 0.6, bornes[0] + duree * 0.8
    # Trou de 35 min avant chaque frontière : la cible regarde 32 min en avant
    trou = timedelta(minutes=35)
    par_jour = features.profil_par_jour(tout.filter(F.col("horodatage") < F.lit(t1))).persist()
    lignes = (features.ajoute_cible(tout, version)
              .filter(F.minute("horodatage") % PAS_MIN == 0).persist())
    app = features.joint_profil(lignes.filter(F.col("horodatage") < F.lit(t1 - trou)), par_jour, True)
    val = features.joint_profil(lignes.filter(F.col("horodatage").between(F.lit(t1), F.lit(t2 - trou))), par_jour)
    tst = features.joint_profil(lignes.filter(F.col("horodatage") >= F.lit(t2)), par_jour)
    jeux = [d.select(*COLS).persist() for d in (app, val, tst)]
    profil = (par_jour.groupBy("troncon_id", "weekend", "quart")
              .agg(F.sum("somme").alias("somme"), F.sum("n").alias("n")))
    return jeux, profil, (t1, t2), lignes


def pipeline(classifieur):
    return Pipeline(stages=[
        StringIndexer(inputCol="type_route", outputCol="type_idx", handleInvalid="keep"),
        OneHotEncoder(inputCol="type_idx", outputCol="type_vec"),
        VectorAssembler(inputCols=features.NUMERIQUES + ["type_vec"], outputCol="brutes"),
        StandardScaler(inputCol="brutes", outputCol="features"),
        classifieur])


def mesures(vp, fp, fn, vn):
    p, r = vp / max(vp + fp, 1), vp / max(vp + fn, 1)
    return {"precision": p, "rappel": r, "f1": 2 * p * r / max(p + r, 1e-9),
            "exactitude": (vp + vn) / max(vp + fp + fn + vn, 1)}


def confusion(df, prevu):
    c = {(bool(l["p"]), l["label"] == 1.0): l["count"]
         for l in df.groupBy(prevu.alias("p"), "label").count().collect()}
    return mesures(c.get((True, True), 0), c.get((True, False), 0), c.get((False, True), 0), c.get((False, False), 0))


def proba(df):
    return df.withColumn("proba", vector_to_array("probability")[1])


def meilleur_seuil(pred):
    """Seuil de probabilité qui maximise le F1 sur la validation."""
    h = {int(l["b"]): (l["pos"], l["n"]) for l in pred.groupBy(F.floor(F.col("proba") * 50).alias("b"))
         .agg(F.sum("label").alias("pos"), F.count("*").alias("n")).collect()}
    total = sum(p for p, _ in h.values())
    essais = []
    for b in range(1, 50):
        vp = sum(p for k, (p, _) in h.items() if k >= b)
        n = sum(n for k, (_, n) in h.items() if k >= b)
        essais.append((mesures(vp, n - vp, total - vp, 0)["f1"], b / 50))
    return max(essais)[1]


def evalue(modele, df, seuil):
    p = proba(modele.transform(df)).persist()
    m = confusion(p, F.col("proba") >= seuil)
    for nom, met in (("auc_pr", "areaUnderPR"), ("auc_roc", "areaUnderROC")):
        m[nom] = BinaryClassificationEvaluator(rawPredictionCol="rawPrediction", metricName=met).evaluate(p)
    p.unpersist()
    return m


def principal():
    spark = session("entrainement")
    version = config.version_active()
    (app, val, tst), profil, (t1, t2), lignes = prepare(spark, version)
    seuil_label = features.seuils(version)[0]
    mlflow.set_experiment("congestion_trafic_casablanca")
    candidats = {
        "regression_logistique": LogisticRegression(maxIter=50, regParam=0.001),
        "gradient_boosting": GBTClassifier(maxIter=40, maxDepth=5, stepSize=0.15, subsamplingRate=0.8, seed=42),
    }
    ident = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    with mlflow.start_run(run_name=f"entrainement_{ident}") as parent:
        n = {k: d.count() for k, d in (("train", app), ("validation", val), ("test", tst))}
        mlflow.log_params({"version_logique": version, "horizon_min": config.HORIZON_MIN, "debut_validation": t1,
                           "debut_test": t2, **{f"lignes_{k}": v for k, v in n.items()}})
        mlflow.log_metric("taux_congestion_test", tst.agg(F.avg("label")).first()[0])
        base = confusion(tst, F.col("taux_moy5") < seuil_label)
        mlflow.log_metrics({f"persistance_{k}": v for k, v in base.items()})
        print("Persistance :", {k: round(v, 3) for k, v in base.items()}, n, flush=True)

        essais = []
        for nom, clf in candidats.items():
            with mlflow.start_run(run_name=nom, nested=True):
                mlflow.log_params({p.name: v for p, v in clf.extractParamMap().items() if p.name in
                                   ("maxIter", "regParam", "maxDepth", "stepSize", "subsamplingRate")})
                m = pipeline(clf).fit(app)
                seuil = meilleur_seuil(proba(m.transform(val)))
                v, t = evalue(m, val, seuil), evalue(m, tst, seuil)
                mlflow.log_param("seuil_decision", seuil)
                mlflow.log_metrics({**{f"val_{k}": x for k, x in v.items()}, **{f"test_{k}": x for k, x in t.items()}})
                print(nom, "seuil", seuil, {k: round(x, 3) for k, x in t.items()}, flush=True)
                if nom == "gradient_boosting":
                    imp = m.stages[-1].featureImportances.toArray()
                    mlflow.log_dict(dict(sorted(zip(features.NUMERIQUES, map(float, imp)), key=lambda x: -x[1])),
                                    "importance_variables.json")
                essais.append((v["f1"], nom, m, seuil, t))
        _, nom, modele, seuil, test = max(essais, key=lambda e: e[0])
        mlflow.log_param("meilleur_modele", nom)
        mlflow.log_metrics({f"test_{k}": x for k, x in test.items()})

        reference, actuel = base["f1"], config.champion()
        if actuel and actuel["version_logique"] == version:
            # Même jeu de test pour le champion, avec son propre profil habituel
            pj = spark.read.format("delta").load(actuel["chemin"] + "/profil")
            tst_c = features.joint_profil(lignes.filter(F.col("horodatage") >= F.lit(t2)), pj)
            f_c = evalue(PipelineModel.load(actuel["chemin"] + "/modele"), tst_c, actuel["seuil"])["f1"]
            mlflow.log_metric("champion_actuel_f1", f_c)
            print("Champion actuel F1 :", round(f_c, 3))
            reference = max(reference, f_c)
        promu = test["f1"] > reference
        mlflow.set_tag("promu", promu)
        if promu:
            # MLflow tente d'abord une écriture directe, impossible via HTTP, puis passe
            # par un dossier temporaire : on masque la trace Java de ce premier essai.
            spark.sparkContext.setLogLevel("OFF")
            info = mlflow.spark.log_model(modele, "modele", registered_model_name=NOM_MODELE,
                                          pip_requirements=["pyspark==3.5.7"], dfs_tmpdir="/tmp/mlflow")
            spark.sparkContext.setLogLevel("ERROR")
            MlflowClient().set_registered_model_alias(NOM_MODELE, "champion", info.registered_model_version)
            chemin = f"{config.LAKE}/modeles/{ident}"
            modele.write().overwrite().save(chemin + "/modele")
            profil.coalesce(1).write.format("delta").mode("overwrite").save(chemin + "/profil")
            config.ecrit_champion({"id": f"{nom}_{ident}", "chemin": chemin, "seuil": seuil, "algorithme": nom,
                                   "version_logique": version, "run_mlflow": parent.info.run_id, "test": test})
            # Garde les trois derniers modèles
            dossier = f"{config.LAKE}/modeles"
            for vieux in sorted(d for d in os.listdir(dossier) if os.path.isdir(f"{dossier}/{d}"))[:-3]:
                shutil.rmtree(f"{dossier}/{vieux}")
        print(f"{nom} : F1 test {test['f1']:.3f} contre {reference:.3f} ->", "promu" if promu else "non promu")


if __name__ == "__main__":
    principal()
