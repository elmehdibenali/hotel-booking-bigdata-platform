# RGPD / Protection des données — Hotel Booking & Revenue Management

Ce document décrit le traitement des données personnelles dans ce projet.
Voir aussi [catalog.md](catalog.md) (généré automatiquement) pour le détail
colonne par colonne.

## Données traitées

La table source `public.bookings` (PostgreSQL) contient, par réservation :
- des données personnelles directes : `guest_name`, `guest_email`,
  `guest_phone` ;
- des données de réservation non-PII : hôtel, type de chambre, canal,
  dates, nombre de personnes, prix, statut.

Aucune autre donnée personnelle n'est collectée (pas de date de naissance,
pas de document d'identité, pas de données de paiement — hors périmètre de
ce projet).

## Base légale

**Ce projet utilise exclusivement des données synthétiques**, générées par
`simulator/` (Faker) : aucune personne réelle n'est concernée. Dans un
contexte de production réel avec de vraies données de réservation, la base
légale serait l'exécution du contrat (la réservation elle-même) pour les
données opérationnelles, et l'intérêt légitime (encadré par une analyse
d'impact) pour les usages analytiques/ML dérivés comme la prédiction
d'annulation.

## Minimisation

- Les couches **Gold** (`kpi_daily`, `cube_bookings`, `features_ml`,
  `predictions`) ne contiennent **aucune colonne PII**, directe ou hachée :
  elles ne portent que des agrégats, des dimensions (hôtel/canal/dates) et
  des identifiants techniques (`booking_id`).
- Le schéma PostgreSQL `analytics` exposé à Superset/Grafana (via
  `export_gold.py`) est une pure reprise des tables Gold : encore une fois,
  aucune PII.
- Le rôle `analyst` (Superset) n'a strictement aucun accès à
  `public.bookings`.
- Le rôle `grafana_monitor` a besoin d'interroger `public.bookings` en
  quasi temps réel (volumétrie, annulations), mais reçoit un `GRANT SELECT`
  **colonne par colonne**, explicitement privé des colonnes PII — voir
  `postgres/security.sql`. Ce n'est pas qu'une convention de requête : la
  base de données refuse elle-même toute lecture de `guest_name`/
  `guest_email`/`guest_phone` par ce rôle.

## Pseudonymisation (couche Silver)

`spark/silver.py` remplace `guest_name`, `guest_email`, `guest_phone` par
un hash SHA-256 salé (`guest_name_hash`, `guest_email_hash`,
`guest_phone_hash`), le sel étant une variable d'environnement
(`PII_SALT`, définie dans `docker-compose.yml`, à remplacer par un secret
réel en production). Seul le **domaine** de l'email est conservé en clair
(`guest_email_domain`), jugé non identifiant à lui seul. Au-delà de Bronze
(qui conserve la donnée brute, nécessaire pour l'audit de la capture CDC),
plus aucune couche ne contient de PII en clair.

Le hash n'est volontairement **pas réversible** (pas de table de
correspondance stockée) : il permet de dédupliquer/recouper un même client
sans jamais pouvoir retrouver son identité à partir du hash seul — sauf
attaque par dictionnaire si le sel était compromis, d'où son stockage en
variable d'environnement plutôt qu'en clair dans le code.

## Rôles d'accès (PostgreSQL)

| Rôle              | Accès                                                              | Usage                        |
|--------------------|---------------------------------------------------------------------|-------------------------------|
| `hotel` (+ `admin`) | Lecture/écriture complète (`public`, `analytics`)                  | ETL (Debezium, export_gold.py) |
| `analyst`          | Lecture seule sur `analytics` uniquement, aucun accès à `public`     | Superset                     |
| `grafana_monitor`  | Lecture de colonnes non-PII de `public.bookings` uniquement          | Grafana                      |

Voir `postgres/security.sql` pour les `GRANT`/`REVOKE` exacts.

## Durée de rétention (proposée)

- **Bronze** (CDC brut + historique CSV) : 90 jours. C'est la couche la
  plus sensible (PII en clair) et la moins utile au-delà d'une fenêtre de
  réconciliation/audit courte — à purger activement (`VACUUM`/suppression
  des partitions anciennes).
- **Silver** (pseudonymisé) : 3 ans, aligné sur une durée usuelle de
  prescription commerciale/comptable. Pas de PII en clair, risque réduit.
- **Gold / analytics / predictions** : illimité en l'état (agrégats et
  scores sans PII), à réévaluer si des données nominatives y étaient un
  jour ajoutées.
- **MLflow** (modèles, métriques) : pas de durée de rétention spécifique
  nécessaire, aucune donnée personnelle n'y est journalisée (seulement des
  métriques de performance et le pipeline Spark).

## Droit à l'effacement

PostgreSQL est la source de vérité : un `DELETE FROM public.bookings WHERE
booking_id = ...` y supprime la réservation. Ce `DELETE` est capturé par
Debezium (CDC) et publié sur Kafka comme un événement `op: "d"` (voir
`spark/bronze_stream.py` / `spark/silver.py`), avec le `before` (dernier
état connu) et `after: null`.

Propagation dans le lakehouse :
1. **Bronze** (`bookings_cdc`) : l'événement de suppression est capturé
   tel quel (trace d'audit — Bronze n'est volontairement jamais réécrit/
   purgé par le pipeline applicatif, seulement par une purge de rétention
   manuelle après 90 jours, voir ci-dessus).
2. **Silver** : `spark/silver.py` exclut explicitement les lignes avec
   `op = "d"` (`is_deleted`) du résultat final — donc, dès le prochain
   recalcul de Silver, la réservation supprimée **disparaît** de
   `silver.bookings` et de tout ce qui en dérive (Gold, `analytics.*`,
   features ML, predictions).
3. Dans l'intervalle entre le `DELETE` et le prochain recalcul Silver/Gold,
   la donnée peut encore apparaître dans Bronze (trace d'audit assumée) —
   point à documenter dans un registre de traitement si ce délai doit être
   borné contractuellement (ce projet ne l'implémente pas, Bronze n'étant
   pas exposé aux utilisateurs finaux).

En résumé : l'effacement dans la source se propage automatiquement par le
flux CDC + le recalcul Silver/Gold, sans action manuelle supplémentaire
dans le lakehouse — à l'exception de la purge différée de la trace Bronze.
