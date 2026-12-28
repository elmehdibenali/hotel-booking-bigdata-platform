"""Configuration Superset minimale pour la demo (backend SQLite inclus
dans l'image, pas de dependances externes supplementaires)."""

import os

# Cle qui signe les sessions. La valeur par defaut est publique : a remplacer
# hors demo.
SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "hotel-demo-secret-key-change-me")

# Droits d'acces par dashboard desactives (inutile avec un seul compte).
FEATURE_FLAGS = {
    "DASHBOARD_RBAC": False,
}

# Protection CSRF des formulaires, sauf pour la route de journalisation.
WTF_CSRF_ENABLED = True
WTF_CSRF_EXEMPT_LIST = ["superset.views.core.log"]
