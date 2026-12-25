"""Simulateur du trafic routier de Casablanca.

Joue le rôle de l'application métier : il écrit dans PostgreSQL, et Debezium
capture ensuite les changements. Les noms des axes sont réels, et la pluie et la
température viennent d'Open-Meteo quand Internet est disponible. Les mesures, les
coordonnées approchées, les incidents et les déclarants sont simulés.

  python simulateur.py historique   # remplit l'historique (une seule fois)
  python simulateur.py live         # ajoute une mesure par tronçon et par pas
"""
import io
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo, reset_tzpath

import numpy as np
import pandas as pd
import psycopg2
import requests

# Le Maroc est repassé à UTC+0 en septembre 2026 : on utilise le paquet tzdata,
# à jour, plutôt que les fuseaux du système de l'image, plus anciens.
reset_tzpath(to=[])
FUSEAU = ZoneInfo("Africa/Casablanca")
GRAINE = 42
CONSERVATION_JOURS = 90      # durée de garde du nom et du téléphone des déclarants

# nom, arrondissement, type, voies, vitesse libre, latitude, longitude
AXES = [
    ("Autoroute urbaine A3 - Sidi Maarouf", "Aïn Chock", "autoroute", 3, 90, 33.525, -7.640),
    ("Autoroute urbaine A3 - Aïn Sebaâ", "Aïn Sebaâ", "autoroute", 3, 90, 33.607, -7.530),
    ("Rocade A5 - Lissasfa", "Hay Hassani", "autoroute", 3, 100, 33.528, -7.672),
    ("Rocade A5 - Tit Mellil", "Sidi Moumen", "autoroute", 3, 100, 33.575, -7.500),
    ("Boulevard Mohammed V", "Sidi Belyout", "boulevard", 2, 50, 33.594, -7.608),
    ("Boulevard Zerktouni", "Anfa", "boulevard", 3, 50, 33.589, -7.631),
    ("Boulevard d'Anfa", "Anfa", "boulevard", 2, 50, 33.592, -7.638),
    ("Boulevard Ghandi", "Maârif", "boulevard", 3, 50, 33.571, -7.655),
    ("Boulevard Abdelmoumen", "Maârif", "boulevard", 3, 50, 33.577, -7.627),
    ("Boulevard Bir Anzarane", "Maârif", "boulevard", 2, 50, 33.578, -7.639),
    ("Boulevard de la Corniche", "Anfa", "boulevard", 2, 60, 33.594, -7.670),
    ("Boulevard Mohammed VI", "Mers Sultan", "boulevard", 3, 60, 33.568, -7.602),
    ("Boulevard de la Résistance", "Sidi Belyout", "boulevard", 2, 50, 33.589, -7.613),
    ("Boulevard Moulay Youssef", "Sidi Belyout", "boulevard", 2, 50, 33.596, -7.629),
    ("Boulevard Al Qods", "Aïn Chock", "boulevard", 3, 60, 33.535, -7.620),
    ("Boulevard Panoramique", "Aïn Chock", "boulevard", 2, 60, 33.546, -7.625),
    ("Boulevard Ambassadeur Ben Aïcha", "Roches Noires", "boulevard", 2, 50, 33.599, -7.585),
    ("Boulevard Moulay Slimane", "Aïn Sebaâ", "boulevard", 2, 60, 33.605, -7.560),
    ("Boulevard Chefchaouni", "Aïn Sebaâ", "boulevard", 2, 60, 33.607, -7.545),
    ("Avenue Hassan II", "Sidi Belyout", "avenue", 3, 50, 33.589, -7.620),
    ("Avenue des FAR", "Sidi Belyout", "avenue", 3, 50, 33.597, -7.612),
    ("Avenue Mers Sultan", "Mers Sultan", "avenue", 2, 50, 33.583, -7.614),
    ("Avenue 2 Mars", "Mers Sultan", "avenue", 2, 50, 33.571, -7.614),
    ("Avenue Moulay Hassan Ier", "Sidi Belyout", "avenue", 2, 50, 33.592, -7.622),
    ("Route d'El Jadida", "Hay Hassani", "route", 3, 70, 33.557, -7.661),
    ("Route de Nouaceur", "Aïn Chock", "route", 3, 70, 33.519, -7.645),
    ("Route de Médiouna", "Sidi Othmane", "route", 2, 60, 33.553, -7.585),
    ("Route d'Azemmour", "Hay Hassani", "route", 2, 60, 33.572, -7.700),
    ("Route de Bouskoura", "Aïn Chock", "route", 2, 70, 33.523, -7.653),
    ("Route de Rabat", "Aïn Sebaâ", "route", 2, 60, 33.612, -7.525),
]
CAPACITE_PAR_VOIE = {"autoroute": 1900, "boulevard": 850, "avenue": 800, "route": 1100}


def troncons():
    """Deux sens par axe, soit 60 tronçons."""
    lignes = []
    for i, (nom, arr, typ, voies, v0, lat, lon) in enumerate(AXES):
        for j, sens in enumerate(("entrant", "sortant")):
            lignes.append((f"T{2 * i + j + 1:03d}", f"{nom} ({sens})", arr, typ, voies,
                           float(v0), voies * CAPACITE_PAR_VOIE[typ],
                           round(lat + 0.0008 * j, 5), round(lon + 0.0008 * j, 5)))
    return pd.DataFrame(lignes, columns=[
        "troncon_id", "nom", "arrondissement", "type_route", "voies",
        "vitesse_libre_kmh", "capacite_vh_h", "latitude", "longitude"])


def _pic(h, centre, largeur):
    return np.exp(-0.5 * ((h - centre) / largeur) ** 2)


def demande(h, jour, entrant):
    """Taux de demande (débit / capacité) selon l'heure locale et le jour."""
    ouvre = jour < 5
    matin = np.where(entrant, 0.72, 0.45) * _pic(h, 8.3, 0.9)
    midi = 0.33 * _pic(h, 12.9, 1.0)
    soir = np.where(entrant, 0.50, 0.78) * _pic(h, 18.2, 1.3)
    base = 0.10 + 0.32 / (1 + np.exp(-(h - 6.8) * 2)) * (1 - 1 / (1 + np.exp(-(h - 21.5) * 1.6)))
    semaine = base + matin + midi + soir
    weekend = base + 0.28 * _pic(h, 12.5, 2.0) + 0.42 * _pic(h, 18.8, 2.2)
    return np.where(ouvre, semaine, weekend)


def bruit_ar(rng, n_t, n_s, phi, sigma):
    """Bruit autorégressif : la congestion persiste d'une minute à l'autre."""
    b = np.zeros((n_t, n_s))
    e = rng.normal(0, sigma, (n_t, n_s))
    b[0] = e[0] / np.sqrt(1 - phi ** 2)
    for t in range(1, n_t):
        b[t] = phi * b[t - 1] + e[t]
    return b


def calcule_mesures(tr, temps, pluie, reduction, ar, rng):
    """Débit, vitesse et occupation pour chaque instant et chaque tronçon."""
    local = temps.tz_convert(FUSEAU)
    h = np.asarray(local.hour + local.minute / 60.0)[:, None]
    jour = np.asarray(local.dayofweek)[:, None]
    entrant = (tr.troncon_id.str[1:].astype(int) % 2 == 1).to_numpy()[None, :]
    attrait = np.random.default_rng(GRAINE).uniform(0.85, 1.40, len(tr))[None, :]
    x = demande(h, jour, entrant) * attrait * np.exp(ar)
    x = x * (1 + 0.05 * np.minimum(pluie[:, None], 4)) / (1 - reduction)
    v0 = tr.vitesse_libre_kmh.to_numpy()[None, :]
    vitesse = v0 * (1 - 0.02 * np.minimum(pluie[:, None], 5)) / (1 + 0.55 * x ** 5)
    vitesse = np.clip(vitesse * rng.normal(1, 0.035, x.shape), 3, 1.15 * v0)
    debit = tr.capacite_vh_h.to_numpy()[None, :] * (1 - reduction) * np.minimum(x, 1 / np.maximum(x, 1) ** 0.4)
    debit = np.maximum(debit * rng.normal(1, 0.04, x.shape), 0)
    densite = debit / np.maximum(vitesse, 3) / tr.voies.to_numpy()[None, :]
    occupation = np.clip(densite * 0.65, 0, 100)
    return debit, vitesse, occupation


def salit(df, rng):
    """Ajoute des défauts réalistes : valeurs nulles, aberrantes, capteurs bloqués et doublons."""
    u = rng.random(len(df))
    df.loc[u < 0.002, "vitesse_kmh"] = np.nan
    df.loc[(u >= 0.002) & (u < 0.004), "vitesse_kmh"] = -1.0
    df.loc[(u >= 0.004) & (u < 0.005), "debit_vh_h"] = 99999.0
    # Capteur bloqué : vitesse nulle alors que des véhicules passent.
    # La logique v1 ne le voit pas, la v2 le rejette (voir commun/config.py).
    df.loc[(u >= 0.008) & (u < 0.012), "vitesse_kmh"] = 0.0
    return pd.concat([df, df[(u >= 0.005) & (u < 0.008)]], ignore_index=True)


def tableau_mesures(tr, temps, debit, vitesse, occupation):
    n_t, n_s = debit.shape
    return pd.DataFrame({
        "troncon_id": np.tile(tr.troncon_id.to_numpy(), n_t),
        "horodatage": np.repeat(np.asarray(temps.strftime("%Y-%m-%dT%H:%M:%SZ")), n_s),
        "debit_vh_h": debit.ravel().round(1),
        "vitesse_kmh": vitesse.ravel().round(2),
        "occupation_pct": occupation.ravel().round(2)})


def copie(cur, df, table):
    tampon = io.StringIO()
    df.to_csv(tampon, index=False, header=False, na_rep="\\N")
    tampon.seek(0)
    cur.copy_expert(f"COPY trafic.{table} ({','.join(df.columns)}) FROM STDIN WITH (FORMAT csv, NULL '\\N')", tampon)


def meteo_reelle(jours):
    """Pluie et température heure par heure à Casablanca (Open-Meteo, sans clé).
    Retourne None si le service est injoignable : on simule alors la météo."""
    if os.environ.get("METEO_REELLE", "oui") != "oui" or jours > 90:
        return None
    try:
        r = requests.get("https://api.open-meteo.com/v1/forecast", timeout=15, params={
            "latitude": 33.57, "longitude": -7.59, "hourly": "precipitation,temperature_2m",
            "past_days": jours + 1, "forecast_days": 2})
        r.raise_for_status()
        h = r.json()["hourly"]
        df = pd.DataFrame({"pluie": h["precipitation"], "temperature": h["temperature_2m"]},
                          index=pd.to_datetime(h["time"], utc=True), dtype=float)
        return df.assign(pluie=df.pluie.fillna(0), temperature=df.temperature.ffill().bfill())
    except (requests.RequestException, KeyError, ValueError) as e:
        print("Météo réelle indisponible, météo simulée :", type(e).__name__, flush=True)
        return None


def meteo_a(reelle, temps):
    """Météo réelle à chaque instant. Le cumul publié à 9 h couvre 8 h - 9 h : on lit l'heure suivante."""
    m = reelle.reindex(temps.ceil("h"), method="nearest")
    return m.pluie.to_numpy(), m.temperature.to_numpy()


def declarant():
    """Personne fictive : préfixe 0600 et chiffres tirés au hasard."""
    prenoms = ["Amine", "Salma", "Youssef", "Imane", "Karim", "Nadia", "Omar", "Hind"]
    noms = ["Alaoui", "Bennani", "Tazi", "Idrissi", "Chraibi", "Fassi"]
    return f"{random.choice(prenoms)} {random.choice(noms)}", f"0600{random.randint(0, 999999):06d}"


TYPES_INCIDENT = [("accident", 0.45), ("panne", 0.30), ("travaux", 0.15), ("manifestation", 0.10)]


def tire_incident(troncon_id, debut, duree_min):
    typ = random.choices([t for t, _ in TYPES_INCIDENT], [p for _, p in TYPES_INCIDENT])[0]
    nom, tel = declarant()
    return (troncon_id, typ, random.choices([1, 2, 3], [5, 3, 2])[0], debut,
            debut + timedelta(minutes=duree_min) if duree_min else None, nom, tel)


INSERT_INCIDENT = """INSERT INTO trafic.incidents
  (troncon_id,type_incident,gravite,debut,fin,declarant_nom,declarant_telephone)
  VALUES (%s,%s,%s,%s,%s,%s,%s)"""


def historique(cnx, jours):
    rng = np.random.default_rng(GRAINE)
    random.seed(GRAINE)
    with cnx.cursor() as cur:
        cur.execute("SELECT count(*) FROM trafic.troncons")
        if cur.fetchone()[0]:
            print("Historique déjà présent, rien à faire.")
            return
        tr = troncons()
        copie(cur, tr, "troncons")
        fin = datetime.now(timezone.utc).replace(second=0, microsecond=0)
        temps = pd.date_range(fin - timedelta(days=jours), fin, freq="1min", inclusive="left")
        n_t, n_s = len(temps), len(tr)

        # Météo réelle si possible, sinon averses simulées de quelques heures
        reelle = meteo_reelle(jours)
        if reelle is not None:
            pluie, temp = meteo_a(reelle, temps)
        else:
            pluie = np.zeros(n_t)
            for _ in range(max(2, jours // 2)):
                d, l = rng.integers(0, n_t), rng.integers(60, 300)
                pluie[d:d + l] = rng.uniform(0.5, 6)
            temp = 16 + 5 * np.sin((np.asarray(temps.hour) - 9) / 24 * 2 * np.pi)
        origine = "simulée" if reelle is None else "open-meteo"
        met = pd.DataFrame({"horodatage": temps.strftime("%Y-%m-%dT%H:%M:%SZ"), "pluie_mm_h": pluie.round(2),
                            "temperature_c": temp.round(1), "origine": origine})
        copie(cur, met.iloc[::10], "meteo")

        # Incidents : environ 12 par jour sur tout le réseau
        reduction = np.zeros((n_t, n_s))
        for _ in range(12 * jours):
            t, s, l = int(rng.integers(0, n_t)), int(rng.integers(0, n_s)), int(rng.integers(20, 110))
            inc = tire_incident(tr.troncon_id[s], temps[t].to_pydatetime(), l)
            if t + l >= n_t:
                continue
            cur.execute(INSERT_INCIDENT, inc)
            reduction[t:t + l, s] = 0.15 * inc[2]

        ar = bruit_ar(rng, n_t, n_s, 0.985, 0.022)
        debit, vitesse, occupation = calcule_mesures(tr, temps, pluie, reduction, ar, rng)
        # Un jour à la fois : la mémoire reste stable même avec 90 jours d'historique
        total = 0
        for d in range(0, n_t, 1440):
            j = slice(d, d + 1440)
            df = salit(tableau_mesures(tr, temps[j], debit[j], vitesse[j], occupation[j]), rng)
            copie(cur, df, "mesures")
            total += len(df)
        cnx.commit()
        print(f"Historique écrit : {total} mesures, {n_s} tronçons, {jours} jours, météo {origine}.")


def live(cnx, pas):
    """Une mesure par tronçon à chaque pas ; l'instant est l'heure réelle."""
    rng = np.random.default_rng()
    tr = troncons()
    ar = rng.normal(0, 0.12, len(tr))
    pluie, temperature, origine, fin_pluie = 0.0, 16.0, "simulée", 0.0
    print(f"Simulation en direct, un relevé toutes les {pas} s.", flush=True)
    while True:
        maintenant = datetime.now(timezone.utc).replace(microsecond=0)
        if time.time() > fin_pluie:                 # météo relue toutes les heures
            reelle = meteo_reelle(1)
            if reelle is not None:
                p, t = meteo_a(reelle, pd.DatetimeIndex([maintenant]))
                pluie, temperature, origine = float(p[0]), float(t[0]), "open-meteo"
            else:
                pluie, origine = float(rng.choice([0, 0, 0, 0, 2.0, 5.0])), "simulée"
                temperature = float(16 + 5 * np.sin((maintenant.hour - 9) / 24 * 2 * np.pi))
            fin_pluie = time.time() + 3600
        with cnx.cursor() as cur:
            cur.execute("INSERT INTO trafic.meteo (horodatage,pluie_mm_h,temperature_c,origine) VALUES (%s,%s,%s,%s)",
                        (maintenant, pluie, temperature, origine))
            # RGPD : la base source oublie aussi le déclarant. Debezium propage l'effacement.
            cur.execute("""UPDATE trafic.incidents SET declarant_nom = NULL, declarant_telephone = NULL
                           WHERE declarant_telephone IS NOT NULL AND debut < %s""",
                        (maintenant - timedelta(days=CONSERVATION_JOURS),))
            # Clôture des incidents terminés (UPDATE capturé par le CDC), puis nouveaux incidents
            cur.execute("""UPDATE trafic.incidents SET fin=%s
                           WHERE fin IS NULL AND debut < %s - (interval '15 min' * (1 + incident_id %% 4))""",
                        (maintenant, maintenant))
            if rng.random() < 0.06 * pas / 60:
                cur.execute(INSERT_INCIDENT, tire_incident(random.choice(list(tr.troncon_id)), maintenant, None))
            cur.execute("SELECT troncon_id, max(gravite) FROM trafic.incidents WHERE fin IS NULL GROUP BY 1")
            actifs = dict(cur.fetchall())
            reduction = np.array([[0.15 * actifs.get(t, 0) for t in tr.troncon_id]])
            ar = 0.985 * ar + rng.normal(0, 0.022, len(tr))
            temps = pd.DatetimeIndex([maintenant])
            mesures = calcule_mesures(tr, temps, np.array([pluie]), reduction, ar[None, :], rng)
            copie(cur, salit(tableau_mesures(tr, temps, *mesures), rng), "mesures")
        cnx.commit()
        time.sleep(pas - time.time() % pas)


if __name__ == "__main__":
    connexion = psycopg2.connect(host=os.environ.get("PGHOST", "postgres"), dbname="trafic",
                                 user="simulateur", password=os.environ["SIMULATEUR_PASSWORD"])
    if sys.argv[1:] == ["historique"]:
        historique(connexion, int(os.environ.get("JOURS_HISTORIQUE", 14)))
    else:
        live(connexion, int(os.environ.get("PAS_LIVE_SECONDES", 60)))
