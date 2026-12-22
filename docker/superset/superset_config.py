import os

SECRET_KEY = os.environ["SUPERSET_SECRET_KEY"]
SQLALCHEMY_DATABASE_URI = os.environ["SUPERSET_DB_URI"]
WTF_CSRF_ENABLED = True
BABEL_DEFAULT_LOCALE = "fr"
LANGUAGES = {"fr": {"flag": "fr", "name": "Français"}, "en": {"flag": "us", "name": "English"}}

# Couleurs lisibles par les personnes daltoniennes
EXTRA_CATEGORICAL_COLOR_SCHEMES = [{
    "id": "trafic", "label": "Trafic", "description": "", "isDefault": True,
    "colors": ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"]}]
EXTRA_SEQUENTIAL_COLOR_SCHEMES = [{
    "id": "trafic_bleu", "label": "Trafic bleu", "description": "", "isDiverging": False, "isDefault": True,
    "colors": ["#eef5fe", "#b6d5f8", "#84b9f3", "#519ced", "#2370cd", "#1757ac", "#0e3d7e"]}]
