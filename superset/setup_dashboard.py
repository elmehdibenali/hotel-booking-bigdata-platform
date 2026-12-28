"""Cree (via l'API REST Superset) la connexion PostgreSQL (role 'analyst',
lecture seule sur le schema analytics), 4 datasets SQL et 4 graphiques, puis
le dashboard "Hotel Revenue Management" (publie), et exporte ce dashboard dans
superset/hotel_revenue_management_dashboard.zip pour le versionner.

Script host (pas dans un conteneur) : utilise seulement la bibliotheque
standard (urllib) pour eviter toute dependance Python supplementaire.

Relancable : les datasets, graphiques et dashboard existants sont mis a jour.

Usage :
    python3 superset/setup_dashboard.py
"""

import json
import sys
import urllib.error
import urllib.parse
import urllib.request
from http.cookiejar import CookieJar

# Acces a Superset (compte de la demo locale).
BASE_URL = "http://localhost:8088"
ADMIN_USER = "admin"
ADMIN_PASSWORD = "admin_demo_pw"

# Connexion a PostgreSQL avec le role "analyst" (lecture seule, sans PII).
DB_NAME = "Postgres Analytics (analyst)"
DB_URI = "postgresql://analyst:analyst_demo_pw@postgres:5432/hotel_db"

DASHBOARD_TITLE = "Hotel Revenue Management"

# Formats d'affichage (d3) par colonne. Sans eux, Superset abrege les grands
# nombres (ex. un booking_id de l'historique s'afficherait "1G").
COLUMN_FORMATS = {
    "revenu": ",.2f",
    "adr": ",.2f",
    "taux_occupation_moyen": ".3f",
    "taux_annulation_moyen": ".3f",
    "probabilite_annulation": ".3f",
    "nb_reservations": ",d",
    "booking_id": "d",
    "hotel_id": "d",
    "prediction_annulation": "d",
}

# ROUND(x, n) n'existe que pour NUMERIC dans PostgreSQL, d'ou les conversions.
DATASETS = [
    {
        "table_name": "kpi_revenue_adr_by_month",
        "sql": (
            "SELECT date_trunc('month', date) AS mois, "
            "ROUND(SUM(revenu)::numeric, 2)::float8 AS revenu, "
            "ROUND(AVG(adr)::numeric, 2)::float8 AS adr "
            "FROM analytics.kpi_daily GROUP BY 1 ORDER BY 1"
        ),
        "chart_name": "Revenu et ADR par mois",
        "columns": ["mois", "revenu", "adr"],
    },
    {
        "table_name": "kpi_occupation_by_hotel",
        "sql": (
            "SELECT hotel_id, "
            "ROUND(AVG(taux_occupation)::numeric, 3)::float8 AS taux_occupation_moyen "
            "FROM analytics.kpi_daily GROUP BY 1 ORDER BY 1"
        ),
        "chart_name": "Taux d'occupation par hotel",
        "columns": ["hotel_id", "taux_occupation_moyen"],
    },
    {
        "table_name": "kpi_cancellation_by_channel",
        "sql": (
            "SELECT channel, "
            "ROUND(AVG(taux_annulation)::numeric, 3)::float8 AS taux_annulation_moyen, "
            "SUM(nb_reservations) AS nb_reservations "
            "FROM analytics.kpi_daily GROUP BY 1 ORDER BY 2 DESC"
        ),
        "chart_name": "Taux d'annulation par canal",
        "columns": ["channel", "taux_annulation_moyen", "nb_reservations"],
    },
    {
        "table_name": "predictions_top_risk",
        "sql": (
            "SELECT booking_id, "
            "ROUND(p.probabilite_annulation::numeric, 3)::float8 AS probabilite_annulation, "
            "prediction_annulation, model_version, scored_at FROM analytics.predictions p "
            "ORDER BY p.probabilite_annulation DESC LIMIT 20"
        ),
        "chart_name": "Reservations a risque (top 20)",
        "columns": ["booking_id", "probabilite_annulation", "prediction_annulation", "model_version", "scored_at"],
    },
]


# Petit client de l'API REST Superset. Les methodes get_or_create_* cherchent
# d'abord l'objet par son nom et ne le creent que s'il n'existe pas.
class SupersetClient:
    def __init__(self, base_url: str):
        self.base_url = base_url
        self.cookie_jar = CookieJar()
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.cookie_jar))
        self.access_token = None
        self.csrf_token = None

    # Envoie une requete HTTP et retourne (code HTTP, reponse JSON).
    def _request(self, method: str, path: str, body=None, auth=True):
        url = f"{self.base_url}{path}"
        data = json.dumps(body).encode() if body is not None else None
        req = urllib.request.Request(url, data=data, method=method)
        req.add_header("Content-Type", "application/json")
        if auth and self.access_token:
            req.add_header("Authorization", f"Bearer {self.access_token}")
        if auth and self.csrf_token:
            req.add_header("X-CSRFToken", self.csrf_token)
        try:
            with self.opener.open(req) as resp:
                raw = resp.read()
                return resp.status, (json.loads(raw) if raw else {})
        except urllib.error.HTTPError as exc:
            raw = exc.read()
            try:
                parsed = json.loads(raw)
            except Exception:  # noqa: BLE001
                parsed = {"raw": raw.decode(errors="replace")}
            return exc.code, parsed

    # Connexion : jeton d'acces, puis jeton CSRF exige pour les modifications.
    def login(self, username: str, password: str):
        status, resp = self._request(
            "POST",
            "/api/v1/security/login",
            {"username": username, "password": password, "provider": "db", "refresh": True},
            auth=False,
        )
        if status != 200:
            raise RuntimeError(f"Login echoue ({status}): {resp}")
        self.access_token = resp["access_token"]

        status, resp = self._request("GET", "/api/v1/security/csrf_token/")
        if status != 200:
            raise RuntimeError(f"CSRF token echoue ({status}): {resp}")
        self.csrf_token = resp["result"]

    # Connexion a la base de donnees.
    def get_or_create_database(self, name: str, uri: str) -> int:
        q = urllib.parse.quote(f"(filters:!((col:database_name,opr:eq,value:'{name}')))", safe="")
        status, resp = self._request("GET", f"/api/v1/database/?q={q}")
        if status == 200 and resp.get("count", 0) > 0:
            return resp["result"][0]["id"]

        status, resp = self._request(
            "POST",
            "/api/v1/database/",
            {"database_name": name, "sqlalchemy_uri": uri, "expose_in_sqllab": True},
        )
        if status not in (200, 201):
            raise RuntimeError(f"Creation DB echouee ({status}): {resp}")
        return resp["id"]

    # Dataset : requete SQL qui alimente un graphique.
    def get_or_create_dataset(self, database_id: int, table_name: str, sql: str) -> int:
        q = urllib.parse.quote(f"(filters:!((col:table_name,opr:eq,value:'{table_name}')))", safe="")
        status, resp = self._request("GET", f"/api/v1/dataset/?q={q}")
        if status == 200 and resp.get("count", 0) > 0:
            dataset_id = resp["result"][0]["id"]
            status, resp = self._request("PUT", f"/api/v1/dataset/{dataset_id}", {"sql": sql})
            if status != 200:
                raise RuntimeError(f"Mise a jour dataset {table_name} echouee ({status}): {resp}")
            return dataset_id

        status, resp = self._request(
            "POST",
            "/api/v1/dataset/",
            {"database": database_id, "table_name": table_name, "sql": sql},
        )
        if status not in (200, 201):
            raise RuntimeError(f"Creation dataset {table_name} echouee ({status}): {resp}")
        return resp["id"]

    # Graphique de type tableau, base sur un dataset.
    def get_or_create_chart(self, dataset_id: int, slice_name: str, columns: list) -> int:
        params = {
            "datasource": f"{dataset_id}__table",
            "viz_type": "table",
            "query_mode": "raw",
            "columns": columns,
            "row_limit": 1000,
            "column_config": {
                c: {"d3NumberFormat": COLUMN_FORMATS[c]} for c in columns if c in COLUMN_FORMATS
            },
        }

        # En Rison (format des filtres), une apostrophe s'echappe avec "!".
        rison_name = slice_name.replace("'", "!'")
        q = urllib.parse.quote(f"(filters:!((col:slice_name,opr:eq,value:'{rison_name}')))", safe="")
        status, resp = self._request("GET", f"/api/v1/chart/?q={q}")
        if status == 200 and resp.get("count", 0) > 0:
            chart_id = resp["result"][0]["id"]
            # query_context (requete memorisee par l'UI) est remis a zero : il
            # contiendrait sinon l'ancienne definition du graphique.
            status, resp = self._request(
                "PUT",
                f"/api/v1/chart/{chart_id}",
                {"params": json.dumps(params), "query_context": None},
            )
            if status != 200:
                raise RuntimeError(f"Mise a jour chart {slice_name} echouee ({status}): {resp}")
            return chart_id

        status, resp = self._request(
            "POST",
            "/api/v1/chart/",
            {
                "slice_name": slice_name,
                "viz_type": "table",
                "datasource_id": dataset_id,
                "datasource_type": "table",
                "params": json.dumps(params),
            },
        )
        if status not in (200, 201):
            raise RuntimeError(f"Creation chart {slice_name} echouee ({status}): {resp}")
        return resp["id"]

    # Dashboard : cree, relie aux graphiques, puis publie.
    def get_or_create_dashboard(self, title: str, chart_ids: list) -> int:
        q = urllib.parse.quote(f"(filters:!((col:dashboard_title,opr:eq,value:'{title}')))", safe="")
        status, resp = self._request("GET", f"/api/v1/dashboard/?q={q}")
        if status == 200 and resp.get("count", 0) > 0:
            dashboard_id = resp["result"][0]["id"]
        else:
            status, resp = self._request("POST", "/api/v1/dashboard/", {"dashboard_title": title})
            if status not in (200, 201):
                raise RuntimeError(f"Creation dashboard echouee ({status}): {resp}")
            dashboard_id = resp["id"]

        # Rattache chaque chart au dashboard (champ "dashboards" sur le chart).
        for chart_id in chart_ids:
            status, resp = self._request("GET", f"/api/v1/chart/{chart_id}")
            existing_dashboards = [d["id"] for d in resp.get("result", {}).get("dashboards", [])]
            if dashboard_id not in existing_dashboards:
                status, resp = self._request(
                    "PUT",
                    f"/api/v1/chart/{chart_id}",
                    {"dashboards": existing_dashboards + [dashboard_id]},
                )
                if status not in (200, 201):
                    print(f"  [avertissement] rattachement chart {chart_id} au dashboard : {status} {resp}")

        status, resp = self._request(
            "PUT", f"/api/v1/dashboard/{dashboard_id}", {"published": True}
        )
        if status != 200:
            raise RuntimeError(f"Publication dashboard echouee ({status}): {resp}")

        return dashboard_id

    # Telecharge le dashboard au format ZIP, pour le versionner dans git.
    def export_dashboard(self, dashboard_id: int, output_path: str):
        url = f"{self.base_url}/api/v1/dashboard/export/?q=!({dashboard_id})"
        req = urllib.request.Request(url, method="GET")
        req.add_header("Authorization", f"Bearer {self.access_token}")
        with self.opener.open(req) as resp:
            data = resp.read()
        with open(output_path, "wb") as f:
            f.write(data)


def main() -> None:
    # --- 1. Connexion a Superset ---
    client = SupersetClient(BASE_URL)
    print("Connexion a Superset...")
    client.login(ADMIN_USER, ADMIN_PASSWORD)

    # --- 2. Connexion a la base PostgreSQL ---
    print(f"Creation/recuperation de la base '{DB_NAME}' (role analyst, lecture seule)...")
    database_id = client.get_or_create_database(DB_NAME, DB_URI)
    print(f"  database_id={database_id}")

    # --- 3. Un dataset et un graphique par element de DATASETS ---
    chart_ids = []
    for ds in DATASETS:
        print(f"Dataset '{ds['table_name']}'...")
        dataset_id = client.get_or_create_dataset(database_id, ds["table_name"], ds["sql"])
        print(f"  dataset_id={dataset_id}")
        print(f"Chart '{ds['chart_name']}'...")
        chart_id = client.get_or_create_chart(dataset_id, ds["chart_name"], ds["columns"])
        print(f"  chart_id={chart_id}")
        chart_ids.append(chart_id)

    # --- 4. Dashboard regroupant les 4 graphiques ---
    print(f"Dashboard '{DASHBOARD_TITLE}'...")
    dashboard_id = client.get_or_create_dashboard(DASHBOARD_TITLE, chart_ids)
    print(f"  dashboard_id={dashboard_id}")

    # --- 5. Export ZIP ---
    output_path = "superset/hotel_revenue_management_dashboard.zip"
    print(f"Export vers {output_path}...")
    client.export_dashboard(dashboard_id, output_path)

    print("\nTermine.")
    print(f"Dashboard : {BASE_URL}/superset/dashboard/{dashboard_id}/")


if __name__ == "__main__":
    main()
