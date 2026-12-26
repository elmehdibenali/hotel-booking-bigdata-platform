# Hotel Booking Big Data Platform

Plateforme décisionnelle pour la réservation hôtelière et le revenue
management. Architecture Lambda organisée en médaillon (Bronze/Silver/Gold)
sur Delta Lake.

Ce dépôt contient le **socle d'ingestion CDC** (Change Data Capture) :
PostgreSQL (source transactionnelle) → Debezium → Kafka, avec Kafka UI pour
l'observation, ainsi que les couches **Bronze et Silver** du lakehouse sur
Delta Lake (voir section [Lakehouse](#lakehouse-bronze--silver)).

## Structure du dépôt

```
hotel-booking-bigdata-platform/
├── docker-compose.yml           # Socle Docker : Postgres, Kafka, Debezium, Kafka UI
├── postgres/
│   └── init.sql                 # Schéma de la table source public.bookings
├── debezium/
│   └── register-postgres.json   # Configuration du connecteur Debezium
├── simulator/                   # Simulateur de réservations (historique + flux live)
├── spark/                       # Jobs Spark + Delta Lake (Bronze/Silver)
├── lakehouse/                   # Données Delta (bronze/silver/quarantine/checkpoints/reports), ignoré par git
├── airflow/                     # (à venir) orchestration Airflow
├── data/                        # CSV généré par le simulateur (ignoré par git)
├── docs/                        # Documentation complémentaire
├── .gitignore
└── README.md
```

## Services du socle Docker

| Service    | Image                              | Port hôte | Rôle                                      |
|------------|-------------------------------------|-----------|--------------------------------------------|
| postgres   | postgres:16                         | 5432      | Base transactionnelle source (CDC via WAL) |
| kafka      | apache/kafka:3.8.0 (mode KRaft)     | 9092      | Bus d'événements                           |
| debezium   | quay.io/debezium/connect:2.7        | 8083      | Connecteur CDC Postgres → Kafka            |
| kafka-ui   | provectuslabs/kafka-ui              | 8080      | Interface web d'observation Kafka/Connect  |
| spark      | build local (bitnami/spark:3.5.3 + Great Expectations/pandas) | -   | Jobs Bronze/Silver sur Delta Lake |

## Démarrage

```bash
docker compose up -d
```

> Le job Silver exige un sel secret dans `.env` : voir
> [Sel de hachage PII](#sel-de-hachage-pii-obligatoire).

Vérifier que les 4 conteneurs sont démarrés et en bonne santé :

```bash
docker compose ps
```

Kafka UI est accessible sur [http://localhost:8080](http://localhost:8080).

## Enregistrement du connecteur Debezium

Une fois les services démarrés (attendre que `debezium` soit healthy) :

```bash
curl -X POST -H "Content-Type: application/json" \
  --data @debezium/register-postgres.json \
  http://localhost:8083/connectors
```

Vérifier le statut du connecteur :

```bash
curl -s http://localhost:8083/connectors/hotel-postgres-connector/status
```

Le champ `"state"` doit valoir `"RUNNING"` pour le connecteur et sa tâche.

## Test du CDC

1. Insérer une réservation de test dans Postgres :

```bash
docker exec -i postgres psql -U hotel -d hotel_db -c "
INSERT INTO public.bookings
  (hotel_id, guest_name, guest_email, guest_phone, room_type, channel,
   booking_date, check_in, check_out, nb_guests, price_total, status)
VALUES
  (1, 'Jean Dupont', 'jean.dupont@example.com', '+33612345678', 'double',
   'direct', CURRENT_DATE, CURRENT_DATE + 1, CURRENT_DATE + 3, 2, 240.00,
   'confirmed');
"
```

2. Lire le topic Kafka `hotel.public.bookings` généré par Debezium :

```bash
docker exec -i kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server kafka:29092 \
  --topic hotel.public.bookings \
  --from-beginning \
  --max-messages 1
```

Un événement JSON contenant les données de la réservation insérée doit
apparaître (champ `"op": "c"` pour une création).

> Sous Git Bash (Windows), préfixer la commande `docker exec` avec
> `MSYS_NO_PATHCONV=1` pour empêcher la conversion du chemin
> `/opt/kafka/...` en chemin Windows.

## Simulateur de réservations

Le dossier `simulator/` contient un projet Python géré avec [uv](https://docs.astral.sh/uv/)
qui génère des réservations réalistes : 5 hôtels, 4 types de chambre, 5
canaux de vente, prix saisonnier avec bruit, et une probabilité d'annulation
qui dépend du délai de réservation, du canal, du prix total et de la durée
du séjour (logique partagée dans `simulator/common.py`).

Installation des dépendances :

```bash
cd simulator
uv sync
```

### Historique (CSV)

Génère un historique de réservations dans `data/bookings_history.csv` :

```bash
uv run generate_history.py --rows 100000 --seed 42 --output ../data/bookings_history.csv
```

Options : `--rows` (défaut 100000), `--seed` (défaut 42), `--output`
(défaut `../data/bookings_history.csv`). Le script affiche le nombre de
lignes, le taux d'annulation global, le revenu moyen par nuit, ainsi que le
taux d'annulation par canal et par tranche de délai de réservation.

### Flux live (PostgreSQL)

Alimente la table `public.bookings` en continu, ce qui déclenche les
événements CDC via Debezium :

```bash
uv run live_simulator.py --rate 2 --seed 42 --duration 30
```

Options : `--rate` (événements/seconde, défaut 2), `--seed` (optionnel),
`--duration` (secondes ; omis = boucle infinie jusqu'à Ctrl+C). La
connexion PostgreSQL se configure via les variables d'environnement
`PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE` (défauts :
`localhost`, `5432`, `hotel`, `hotel`, `hotel_db`). Le flux génère ~70 %
d'INSERT, ~27 % d'UPDATE (annulation, check-in, no-show, changement de
dates) et ~3 % de DELETE, et chaque opération est journalisée dans la
console.

## Lakehouse (Bronze / Silver)

Le conteneur `spark` tourne en continu (`sleep infinity`) ; les jobs se
lancent avec `docker exec` + `spark-submit`. Important : utiliser
`docker exec spark bash -c "..."` (sans `-l`), car un shell de connexion
réinitialise le `PATH` défini dans l'image et masque `spark-submit`/`python3`.

Tous les jobs ont besoin des packages Delta Lake et Kafka :

```bash
MSYS_NO_PATHCONV=1 docker exec spark bash -c "
  cd /opt/bitnami/spark/apps && spark-submit \
    --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    <script>.py
"
```

> Sous Git Bash (Windows), préfixer avec `MSYS_NO_PATHCONV=1` pour éviter la
> conversion de chemins par `docker exec`.

### 1. Bronze batch (historique CSV)

Lit `data/bookings_history.csv` et écrit la table Delta
`lakehouse/bronze/bookings_batch` sans transformation (ajoute seulement
`ingestion_ts` et `source="csv_history"`) :

```bash
MSYS_NO_PATHCONV=1 docker exec spark bash -c "
  cd /opt/bitnami/spark/apps && spark-submit \
    --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    bronze_batch.py
"
```

### 2. Bronze streaming (CDC Kafka)

Structured Streaming depuis le topic `hotel.public.bookings` vers la table
Delta `lakehouse/bronze/bookings_cdc` (JSON Debezium brut + métadonnées
Kafka). `startingOffsets=earliest` au premier lancement, puis reprise sur
checkpoint (`lakehouse/checkpoints/bookings_cdc`) :

```bash
# tourne indéfiniment (Ctrl+C pour arrêter), ou --duration N pour un arrêt auto
MSYS_NO_PATHCONV=1 docker exec spark bash -c "
  cd /opt/bitnami/spark/apps && spark-submit \
    --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    bronze_stream.py --duration 180
"
```

Pendant que le stream tourne, générer du trafic avec le simulateur live
(voir section précédente) pour alimenter le topic.

### 3. Silver (unification, qualité, PII)

Unifie Bronze batch + CDC, déduplique par `booking_id` (ligne la plus
récente, exclut les suppressions), masque la PII (hash SHA-256 salé sur
`guest_name`/`guest_email`/`guest_phone`, ne conserve que le domaine de
l'email), valide la qualité avec Great Expectations (booking_id unique non
nul, `price_total > 0`, `check_out > check_in`, `status` dans l'ensemble
autorisé, `nb_guests >= 1`). Les lignes valides vont dans
`lakehouse/silver/bookings`, les invalides dans `lakehouse/quarantine/bookings`,
et un rapport qualité dans `lakehouse/reports/silver_quality_report.json` :

```bash
MSYS_NO_PATHCONV=1 docker exec spark bash -c "
  cd /opt/bitnami/spark/apps && spark-submit \
    --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    silver.py
"
```

#### Sel de hachage PII (obligatoire)

`silver.py` refuse de démarrer si `PII_SALT` n'est pas défini ou vaut
l'ancienne valeur par défaut `change-me-dev-salt`. Avant le premier lancement :

```bash
cp .env.example .env
openssl rand -hex 32        # copier le résultat dans PII_SALT, dans .env
docker compose up -d spark  # recrée le conteneur avec le nouveau sel
```

Le fichier `.env` est ignoré par git : ne jamais le commiter. Changer le sel
change tous les hashs ; Silver est entièrement recalculée à chaque exécution,
donc relancer le pipeline suffit.

Pour une démo sans secret, mettre `ALLOW_DEV_SALT=1` dans `.env` : le sel
public est alors utilisé, avec un avertissement dans les logs.

### Format réel des messages Debezium (vérifié)

Avec `decimal.handling.mode` par défaut (precise) et `schemas.enable=false` :
- les colonnes `DATE` (`booking_date`, `check_in`, `check_out`) sont des
  entiers = nombre de jours depuis epoch (1970-01-01) ;
- la colonne `NUMERIC(10,2)` (`price_total`) est encodée en base64, valeur
  non scalée (diviser par 100 pour obtenir le montant réel) ;
- `updated_at` est une chaîne ISO 8601.

`spark/silver.py` décode ces formats explicitement (`decode_price`,
`date_add` depuis epoch).

## Gold, cube analytique et ML (MLflow)

### Service MLflow

`docker-compose.yml` ajoute un service `mlflow` (image officielle
`ghcr.io/mlflow/mlflow:v2.17.2`), backend de tracking SQLite et artefacts
sur un volume partagé (`mlflow_data`) monté à la fois dans `mlflow` et dans
`spark` (sous `/mlflow`). Le conteneur `spark` installe le client Python
`mlflow` et accède au serveur via `http://mlflow:5000` (variable d'env
`MLFLOW_TRACKING_URI`, déjà définie dans `docker-compose.yml`).

```bash
docker compose up -d mlflow spark
```

UI MLflow : [http://localhost:5000](http://localhost:5000).

### 1. KPI journaliers et cube (Gold)

`spark/gold_kpi.py` lit `lakehouse/silver/bookings` et écrit :
- `lakehouse/gold/cube_bookings` : table denormalisee par reservation (prete
  pour des requetes CUBE/ROLLUP) ;
- `lakehouse/gold/kpi_daily` : KPI par **date de sejour (check_in)**, hotel,
  canal — nb_reservations, nb_annulations, taux_annulation, revenu (hors
  annulees), nuitees, ADR, taux_occupation (capacite par defaut 100 chambres
  par hotel, configurable dans `CAPACITY_PER_HOTEL`).

> Choix documenté : les nuitées/revenu d'un séjour sont attribués en bloc à
> sa date d'arrivée (check-in), pas répartis nuit par nuit sur tout le
> séjour. C'est une simplification : une occupation journalière "exacte"
> demanderait d'éclater chaque séjour en une ligne par nuit occupée.

```bash
MSYS_NO_PATHCONV=1 docker exec spark bash -c "
  cd /opt/bitnami/spark/apps && spark-submit \
    --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    gold_kpi.py
"
```

### 2. Démo cube (CUBE / ROLLUP)

`spark/cube_demo.py` exécute 3 requêtes Spark SQL (`ROLLUP` mois×hôtel,
`CUBE` hôtel×canal, `CUBE` canal×type de chambre) sur `cube_bookings` :

```bash
MSYS_NO_PATHCONV=1 docker exec spark bash -c "
  cd /opt/bitnami/spark/apps && spark-submit \
    --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    cube_demo.py
"
```

### 3. Features ML

`spark/features.py` construit `lakehouse/gold/features_ml` avec uniquement
des variables connues **au moment de la réservation** (lead_time_days,
nights, price_per_night, price_total, channel, room_type, nb_guests,
booking_month, booking_dow, checkin_month). `status`/`updated_at` ne sont
jamais utilisés comme feature — ils servent seulement à calculer :
- `is_cancelled` (label, 1 si `status == 'cancelled'`) ;
- `is_resolved` (True si le séjour est "terminé" — cancelled/checked_in/
  no_show — False si `status == 'confirmed'`, c'est-à-dire un séjour futur
  dont l'issue n'est pas encore connue).

```bash
MSYS_NO_PATHCONV=1 docker exec spark bash -c "
  cd /opt/bitnami/spark/apps && spark-submit \
    --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    features.py
"
```

### 4. Entraînement (Spark MLlib + MLflow)

`spark/train_model.py` entraîne, sur les lignes `is_resolved=True` :
- une régression logistique (baseline) ;
- un `RandomForestClassifier` (100 arbres) ;

avec un pipeline commun (`StringIndexer` + `OneHotEncoder` sur
`channel`/`room_type`, puis `VectorAssembler`). Le split train/test se fait
**par date de réservation** (les 20% les plus récentes vont au test), pas
aléatoirement, pour évaluer le modèle comme s'il prédisait l'avenir. Chaque
run est loggé dans MLflow (paramètres, métriques AUC ROC/AUC
PR/F1/précision/rappel, modèle Spark). Le meilleur des deux (AUC ROC) est
enregistré dans le Model Registry sous le nom `cancellation_model`.

```bash
MSYS_NO_PATHCONV=1 docker exec spark bash -c "
  cd /opt/bitnami/spark/apps && spark-submit \
    --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    train_model.py
"
```

Résultats obtenus sur le jeu de données synthétique actuel :

| model               | auc_roc | auc_pr | f1   | precision | recall |
|---------------------|---------|--------|------|-----------|--------|
| logistic_regression | 0.688   | 0.472  | 0.607| 0.681     | 0.703  |
| random_forest       | 0.683   | 0.462  | 0.594| 0.679     | 0.700  |

### 5. Scoring

`spark/score.py` charge la dernière version de `cancellation_model` dans le
registry, score les lignes `is_resolved=False` (réservations futures /
non terminées) et écrit `lakehouse/gold/predictions` (booking_id,
probabilité d'annulation, prédiction, version du modèle, date de scoring) :

```bash
MSYS_NO_PATHCONV=1 docker exec spark bash -c "
  cd /opt/bitnami/spark/apps && spark-submit \
    --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    score.py
"
```

## Orchestration, Dashboards et Gouvernance

Au-delà du pipeline Spark manuel, le projet expose le Gold en SQL, orchestre
le pipeline complet avec Airflow, offre deux dashboards (BI + monitoring
temps réel) et documente la gouvernance des données (catalogue + RGPD).

### 1. Export du Gold vers PostgreSQL (`spark/export_gold.py`)

Exporte `gold/kpi_daily` et `gold/predictions` (Delta) vers PostgreSQL, via
JDBC, dans un schéma dédié `analytics` (zéro colonne PII) :

```bash
MSYS_NO_PATHCONV=1 docker exec spark bash -c "
  cd /opt/bitnami/spark/apps && spark-submit \
    --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3,org.postgresql:postgresql:42.7.4 \
    export_gold.py
"
```

Résultat vérifié : `analytics.kpi_daily` (19 127 lignes), `analytics.predictions`
(2 905 lignes).

### 2. Rôles PostgreSQL (`postgres/security.sql`)

Script idempotent appliqué automatiquement au premier démarrage de Postgres
(`docker-entrypoint-initdb.d/02_security.sql`), ou manuellement :

```bash
docker exec -i postgres psql -U hotel -d hotel_db < postgres/security.sql
```

Rôles créés :

| Rôle              | Accès                                                                 | Mot de passe (démo) |
|-------------------|------------------------------------------------------------------------|----------------------|
| `admin`           | Tous droits sur `analytics`                                           | `admin_demo_pw`      |
| `analyst`         | Lecture seule sur `analytics` uniquement ; **aucun accès** à `public` (donc aucune PII) | `analyst_demo_pw`    |
| `grafana_monitor` | Lecture sur `public.bookings`, **colonne par colonne** (exclut `guest_name`, `guest_email`, `guest_phone`) | `grafana_demo_pw`    |

Le `GRANT SELECT` colonne par colonne pour `grafana_monitor` est une défense
en profondeur : même un `SELECT *` ne peut pas lire les colonnes PII, l'accès
est refusé au niveau du moteur SQL, pas seulement par convention de requête.

Vérifié : `analyst` → `permission denied for table bookings` sur `public`,
mais lecture OK sur `analytics.kpi_daily`/`analytics.predictions` ;
`grafana_monitor` → lecture OK sur les colonnes autorisées, refus sur
`guest_email`.

### 3. Orchestration avec Airflow

Service `airflow` (`apache/airflow:2.10.3-python3.12` + Docker CLI, exécuteur
`SequentialExecutor` + SQLite — suffisant pour un DAG linéaire sans
parallélisme) lancé en mode `standalone` (webserver + scheduler + triggerer
dans un seul conteneur).

- UI : http://localhost:8081
- Identifiants : `admin` / mot de passe généré au premier démarrage, visible
  via `docker logs airflow | grep "Login with username"`.

Le DAG `hotel_pipeline` (`airflow/dags/hotel_pipeline.py`) enchaîne :

```
bronze_batch >> silver >> gold_kpi >> features >> train_model >> score >> export_gold
```

Chaque tâche est un `BashOperator` qui réutilise la commande manuelle
`docker exec spark bash -c "... spark-submit ..."` déjà validée (pas de
`DockerOperator` : plus simple pour une démo, le conteneur `airflow` tourne
en `root` avec le socket Docker monté). Déclenchement manuel :

```bash
docker exec airflow airflow dags unpause hotel_pipeline   # une seule fois : pausé par défaut à la création
docker exec airflow airflow dags trigger hotel_pipeline
docker exec airflow airflow tasks states-for-dag-run hotel_pipeline "<run_id>"
```

Vérifié : exécution complète du DAG réussie, les 7 tâches en `success`,
durée totale ~10 min 30 s.

### 4. Dashboard BI avec Superset

Service `superset` (`apache/superset:3.1.0`, SQLite interne, init
`db upgrade && fab create-admin && init`).

- UI : http://localhost:8088
- Identifiants : `admin` / `admin_demo_pw`

Le dashboard **"Hotel Revenue Management"** (connexion PostgreSQL au rôle
`analyst`, donc lecture seule et sans PII) a été créé entièrement via
l'API REST Superset par `superset/setup_dashboard.py` (script host, stdlib
uniquement) :

```bash
python superset/setup_dashboard.py
```

4 graphiques (tables) :
- Revenu et ADR par mois (`analytics.kpi_daily`)
- Taux d'occupation moyen par hôtel
- Taux d'annulation par canal
- Top 20 réservations à risque (`analytics.predictions`)

Dashboard exporté pour versioning dans
`superset/hotel_revenue_management_dashboard.zip`.

### 5. Monitoring temps réel avec Grafana

Service `grafana` (`grafana/grafana:11.3.0`), datasource et dashboard
provisionnés par fichiers (`grafana/provisioning/`).

- UI : http://localhost:3000
- Identifiants : `admin` / `admin_demo_pw`

Datasource `Postgres Hotel` → PostgreSQL avec le rôle `grafana_monitor`
(lecture restreinte, colonne par colonne, sans PII — voir section 2).

Dashboard **"Monitoring temps réel"** (rafraîchissement 5 s, fenêtre
15 min) : réservations/annulations par minute, dernière mise à jour, total
d'événements. Vérifié en conditions réelles : avant un run du simulateur,
`total événements (15 min) = 0` ; après 30 s de simulateur
(`uv run live_simulator.py --rate 5 --seed 42 --duration 30`, 143
opérations), `total événements (15 min) = 126` et l'horodatage de dernière
mise à jour a bien avancé — le panneau bouge bien en direct.

### 6. Gouvernance des données

`spark/catalog.py` génère, à partir des schémas Delta réels (pas d'une
description statique), un catalogue de données :

```bash
MSYS_NO_PATHCONV=1 docker exec spark bash -c "
  cd /opt/bitnami/spark/apps && spark-submit \
    --packages io.delta:delta-spark_2.12:3.2.0,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 \
    catalog.py
"
```

Sort `governance/catalog.md` et `governance/catalog.json` (table, couche,
colonne, type, description, `is_pii`, traitement PII, propriétaire,
source). Vérifié : 82 lignes (colonnes × tables) sur 7 tables.

`governance/RGPD.md` documente : données traitées, base légale (données
synthétiques), minimisation, pseudonymisation (hash SHA-256 salé pour
`guest_name`/`guest_email`/`guest_phone`, domaine d'e-mail conservé en
clair), table des rôles d'accès, durées de conservation proposées, et le
droit à l'effacement (DELETE Postgres → capturé par Debezium/CDC → exclu
du prochain recalcul Silver/Gold via `is_deleted`).

## Arrêt

```bash
docker compose down
```

Pour supprimer également les volumes (reset complet des données Postgres) :

```bash
docker compose down -v
```
