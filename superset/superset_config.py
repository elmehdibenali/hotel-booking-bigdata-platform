"""Configuration Superset minimale pour la demo (backend SQLite inclus
dans l'image, pas de dependances externes supplementaires)."""

import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "hotel-demo-secret-key-change-me")

FEATURE_FLAGS = {
    "DASHBOARD_RBAC": False,
}

WTF_CSRF_ENABLED = True
WTF_CSRF_EXEMPT_LIST = ["superset.views.core.log"]
