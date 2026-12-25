"""Chemins du lakehouse, version active et règles métier versionnées."""
import json
import os
from pathlib import Path

LAKE = os.environ.get("LAKE", "/lake")
KAFKA = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
FUSEAU = "Africa/Casablanca"
HORIZON_MIN = 30
_ACTIVE = Path(LAKE) / "version_active.json"
_CHAMPION = Path(LAKE) / "modeles" / "champion.json"

# Règle de classement du trafic : taux = vitesse mesurée / vitesse libre.
# (seuil de congestion, seuil de trafic dense), par type de route.
# Changer de logique = ajouter une version ici puis lancer le DAG rejeu_kappa.
LOGIQUES = {
    "v1": {t: (0.50, 0.75) for t in ("autoroute", "route", "boulevard", "avenue")},
    "v2": {"autoroute": (0.60, 0.80), "route": (0.55, 0.75),
           "boulevard": (0.45, 0.70), "avenue": (0.45, 0.70)},
}
# Règles de qualité ajoutées par une version, à l'entrée de Silver. Une mesure rejetée
# en v2 était acceptée en v1 : il faut donc relire le journal, pas seulement recalculer Gold.
REGLES_EN_PLUS = {"v1": {}, "v2": {"capteur_bloque": "vitesse_kmh = 0 AND debit_vh_h > 0"}}


def _ecrit(chemin, contenu):
    """Écriture atomique : un lecteur ne voit jamais un fichier à moitié écrit."""
    chemin.parent.mkdir(parents=True, exist_ok=True)
    tmp = chemin.with_suffix(".tmp")
    tmp.write_text(json.dumps(contenu, ensure_ascii=False, indent=1))
    os.replace(tmp, chemin)


def version_active():
    if not _ACTIVE.exists():
        _ecrit(_ACTIVE, {"version": "v1"})
    return json.loads(_ACTIVE.read_text())["version"]


def active_version(version):
    _ecrit(_ACTIVE, {"version": version})


def table(couche, nom, version=None):
    return f"{LAKE}/{version or version_active()}/{couche}/{nom}"


def checkpoint(nom, version):
    return f"{LAKE}/{version}/_checkpoints/{nom}"


def champion():
    return json.loads(_CHAMPION.read_text()) if _CHAMPION.exists() else None


def ecrit_champion(infos):
    _ecrit(_CHAMPION, infos)
