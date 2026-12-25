"""Tests des règles métier, sans Kafka ni PostgreSQL.

  docker compose run --rm --no-deps --entrypoint /opt/venv/bin/python flux -m unittest discover -s tests -v
"""
import sys
import tempfile
import unittest
from datetime import datetime, timedelta, timezone

sys.path[:0] = ["/opt/projet/jobs", "/opt/projet/simulateur"]

from pyspark.sql import functions as F

import flux
import gold
import simulateur
from commun import config, decision, features, qualite
from commun.etapes_ml import Calendrier, ProfilHabituel
from commun.session import session

T0 = datetime(2026, 12, 14, 8, 0, tzinfo=timezone.utc)      # un lundi
MESURES = "troncon_id string, horodatage timestamp, debit_vh_h double, vitesse_kmh double, occupation_pct double"


class TestLogique(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.s = session("tests")
        cls.troncons = cls.s.createDataFrame(simulateur.troncons())
        cls.meteo = cls.s.createDataFrame([(T0, 1.0, 15.0)], "horodatage timestamp, pluie_mm_h double, temperature_c double")
        cls.incidents = cls.s.createDataFrame(
            [("T010", T0 + timedelta(minutes=30), T0 + timedelta(minutes=50), 2)],
            "troncon_id string, debut timestamp, fin timestamp, gravite int")

    def mesures(self, vitesse, n=90):
        """T010 est un boulevard limité à 50 km/h."""
        return self.s.createDataFrame(
            [("T010", T0 + timedelta(minutes=i), 800.0, float(vitesse(i)), 20.0) for i in range(n)], MESURES)

    def enrichit(self, m):
        return features.enrichit(m, self.troncons, self.meteo, self.incidents)

    def test_quarantaine(self):
        lignes = [("T001", T0, 500.0, 40.0, 10.0), ("T001", T0, 500.0, -1.0, 10.0), ("T001", T0, 99999.0, 40.0, 10.0),
                  ("T001", T0, 500.0, None, 10.0), (None, T0, 500.0, 40.0, 10.0)]
        bons, rejets = qualite.separe(self.s.createDataFrame(lignes, MESURES))
        self.assertEqual(bons.count(), 1)
        self.assertEqual({r["motifs"][0] for r in rejets.collect()},
                         {"vitesse_hors_bornes", "debit_hors_bornes", "vitesse_absente", "troncon_inconnu"})

    def test_capteur_bloque_rejete_en_v2(self):
        """La v2 change une règle de Silver : c'est ce qui rend le rejeu Kappa nécessaire."""
        m = self.mesures(lambda i: 0 if i == 3 else 40, n=10)
        self.assertEqual([qualite.separe(m, "mesures", v)[1].count() for v in ("v1", "v2")], [0, 1])

    def test_quarantaine_incidents(self):
        lignes = [("T001", "panne", 2, T0, None), ("T001", "panne", 9, T0, None), ("T001", "panne", 1, T0, T0 - timedelta(hours=1))]
        d = self.s.createDataFrame(lignes, "troncon_id string, type_incident string, gravite int, debut timestamp, fin timestamp")
        bons, rejets = qualite.separe(d, "incidents")
        self.assertEqual((bons.count(), sorted(r["motifs"][0] for r in rejets.collect())),
                         (1, ["dates_incoherentes", "gravite_invalide"]))

    def test_great_expectations(self):
        controle = qualite.Controles()
        self.assertTrue(controle.valide("mesures", self.mesures(lambda i: 40))[0])
        self.assertFalse(controle.valide("mesures", self.mesures(lambda i: -5 if i % 2 else 40))[0])
        self.assertTrue(controle.valide("troncons", self.troncons)[0])
        self.assertTrue(controle.valide("meteo", self.meteo)[0])

    def test_variables_sans_futur(self):
        """Modifier le futur ne doit changer aucune variable calculée à t."""
        coupe = F.lit(T0 + timedelta(minutes=40))
        a = self.enrichit(self.mesures(lambda i: 40)).filter(F.col("horodatage") <= coupe)
        b = self.enrichit(self.mesures(lambda i: 40 if i <= 40 else 5)).filter(F.col("horodatage") <= coupe)
        cols = ["horodatage"] + features.MESUREES
        self.assertEqual(a.select(cols).orderBy("horodatage").collect(), b.select(cols).orderBy("horodatage").collect())

    def test_pluie_sans_futur(self):
        """Une averse relevée à 08:50 ne doit pas être connue à 08:05."""
        meteo = self.s.createDataFrame([(T0, 0.0), (T0 + timedelta(minutes=50), 6.0)], "horodatage timestamp, pluie_mm_h double")
        d = features.enrichit(self.mesures(lambda i: 40), self.troncons, meteo, self.incidents)
        pluie = {int((r["s"] - T0.timestamp()) / 60): r["pluie_mm_h"] for r in d.collect()}
        self.assertEqual((pluie[5], pluie[49], pluie[55]), (0.0, 0.0, 6.0))

    def test_cible_a_30_minutes(self):
        """Ralentissement à t=60 : la cible bascule pour les instants proches de t=30."""
        d = features.ajoute_cible(self.enrichit(self.mesures(lambda i: 45 if i < 60 else 10)), "v1")
        lab = {int((r["s"] - T0.timestamp()) / 60): r["label"] for r in d.select("s", "label").collect()}
        self.assertEqual((lab[20], lab[27], lab[32], lab[40]), (0.0, 0.0, 1.0, 1.0))

    def test_incident_actif(self):
        d = {int((r["s"] - T0.timestamp()) / 60): r["gravite_incident"]
             for r in self.enrichit(self.mesures(lambda i: 40)).collect()}
        self.assertEqual((d[29], d[30], d[49], d[50]), (0, 2, 2, 0))

    def test_profil_exclut_le_jour(self):
        """Avec un seul jour d'historique, le profil ne doit pas contenir ce jour."""
        e = Calendrier().transform(features.ajoute_cible(self.enrichit(self.mesures(lambda i: 45 if i < 60 else 10)), "v1"))
        r = ProfilHabituel(tempfile.mkdtemp() + "/profil").fit(e).transform(e).collect()
        self.assertTrue(r and all(abs(l["profil_cible"] - l["taux_moy30"]) < 1e-9 for l in r))

    def test_calendrier(self):
        """Lundi 14/12/2026 à 08:00 UTC, soit 08:00 à Casablanca : l'instant visé est 08:30."""
        l = Calendrier().transform(self.mesures(lambda i: 40, n=1)).first()
        self.assertEqual((l["weekend"], l["quart"]), (0, 34))

    def test_decision(self):
        """Un tronçon qui roule mais va saturer passe en bascule, avec une action."""
        lignes = [("dense", True, 0.8, "boulevard", 0, 1000.0), ("congestionné", True, 0.9, "route", 3, 1000.0),
                  ("fluide", None, None, "route", 0, 1000.0)]
        d = self.s.createDataFrame(lignes, "niveau string, congestion_prevue_30min boolean, probabilite_congestion_30min double, "
                                           "type_route string, gravite_incident int, debit_vh_h double")
        r = [(l["bascule_prevue"], l["vehicules_exposes"], l["action_conseillee"]) for l in decision.ajoute_decision(d).collect()]
        self.assertEqual(r, [(True, 400.0, "Allonger les feux verts"), (False, 450.0, "Envoyer une équipe d'intervention"),
                             (False, 0.0, "Rien à faire")])

    def test_niveaux_par_version(self):
        d = self.s.createDataFrame([("autoroute", 0.55), ("boulevard", 0.47)], "type_route string, taux double")
        n = {v: [r[0] for r in d.select(features.niveau(F.col("taux"), v)).collect()] for v in ("v1", "v2")}
        self.assertEqual(n, {"v1": ["dense", "congestionné"], "v2": ["congestionné", "dense"]})

    def test_suivi_des_predictions(self):
        """Congestion réelle à partir de t=60 : l'alerte émise à t=32 est juste, celle à t=10 est fausse."""
        ancien, config.LAKE = config.LAKE, tempfile.mkdtemp()
        try:
            ecrit = lambda d, c, n: d.write.format("delta").save(config.table(c, n, "v1"))
            ecrit(self.mesures(lambda i: 45 if i < 60 else 10), "silver", "mesures")
            ecrit(self.troncons, "silver", "troncons")
            ecrit(self.s.createDataFrame(
                [("T010", T0 + timedelta(minutes=m), "m1", p) for m, p in ((10, True), (15, False), (32, True), (35, False))],
                "troncon_id string, horodatage timestamp, modele string, congestion_prevue_30min boolean"),
                "gold", "trafic_temps_reel")
            r = gold.suivi_predictions(self.s, "v1").first()
        finally:
            config.LAKE = ancien
        self.assertEqual((r["nb_predictions"], r["exactitude"], r["precision"], r["rappel"]), (4, 0.5, 0.5, 0.5))

    def test_decodage_debezium(self):
        msg = ('{"before":{"incident_id":7,"troncon_id":"T003"},"after":null,"op":"d","source":{"lsn":42}}')
        df = self.s.createDataFrame([("casa.trafic.incidents", 5, msg, T0)],
                                    "source string, offset bigint, valeur string, ingere_le timestamp")
        l = flux.decode(df, "incidents").first()
        self.assertEqual((l["op"], l["incident_id"], l["lsn"]), ("d", 7, 42))


if __name__ == "__main__":
    unittest.main()
