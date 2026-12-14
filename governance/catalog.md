# Catalogue de donnees

Genere automatiquement par `spark/catalog.py` a partir des schemas
Delta reels du lakehouse. Ne pas editer a la main : relancer le script.

| Table | Couche | Colonne | Type | PII | Traitement PII | Description | Proprietaire | Source |
|---|---|---|---|---|---|---|---|---|
| bronze.bookings_batch | Bronze | hotel_id | int | non |  | Identifiant de l'hotel (1 a 5) | Data Engineering | CSV historique (simulator/generate_history.py) |
| bronze.bookings_batch | Bronze | guest_name | string | OUI | PII en clair (Bronze uniquement) -> hachee en Silver (SHA-256 sale, sel=PII_SALT) | Nom du client | Data Engineering | CSV historique (simulator/generate_history.py) |
| bronze.bookings_batch | Bronze | guest_email | string | OUI | PII en clair (Bronze uniquement) -> hachee en Silver (SHA-256 sale, sel=PII_SALT) ; seul le domaine est conserve en clair | Email du client | Data Engineering | CSV historique (simulator/generate_history.py) |
| bronze.bookings_batch | Bronze | guest_phone | string | OUI | PII en clair (Bronze uniquement) -> hachee en Silver (SHA-256 sale, sel=PII_SALT) | Telephone du client | Data Engineering | CSV historique (simulator/generate_history.py) |
| bronze.bookings_batch | Bronze | room_type | string | non |  | Type de chambre (single/double/suite/family) | Data Engineering | CSV historique (simulator/generate_history.py) |
| bronze.bookings_batch | Bronze | channel | string | non |  | Canal de vente (direct/booking/expedia/agence/telephone) | Data Engineering | CSV historique (simulator/generate_history.py) |
| bronze.bookings_batch | Bronze | booking_date | date | non |  | Date a laquelle la reservation a ete passee | Data Engineering | CSV historique (simulator/generate_history.py) |
| bronze.bookings_batch | Bronze | check_in | date | non |  | Date d'arrivee | Data Engineering | CSV historique (simulator/generate_history.py) |
| bronze.bookings_batch | Bronze | check_out | date | non |  | Date de depart | Data Engineering | CSV historique (simulator/generate_history.py) |
| bronze.bookings_batch | Bronze | nb_guests | int | non |  | Nombre de personnes | Data Engineering | CSV historique (simulator/generate_history.py) |
| bronze.bookings_batch | Bronze | price_total | double | non |  | Montant total de la reservation (EUR) | Data Engineering | CSV historique (simulator/generate_history.py) |
| bronze.bookings_batch | Bronze | status | string | non |  | Statut (confirmed/cancelled/checked_in/no_show) | Data Engineering | CSV historique (simulator/generate_history.py) |
| bronze.bookings_batch | Bronze | ingestion_ts | timestamp | non |  | Horodatage technique d'ingestion dans le lakehouse | Data Engineering | CSV historique (simulator/generate_history.py) |
| bronze.bookings_batch | Bronze | source | string | non |  | Origine de la ligne (csv_history / cdc_kafka) | Data Engineering | CSV historique (simulator/generate_history.py) |
| bronze.bookings_cdc | Bronze | value | string | non |  | Message Debezium brut (JSON), tel que recu du topic Kafka | Data Engineering | Kafka CDC (Debezium -> PostgreSQL public.bookings) |
| bronze.bookings_cdc | Bronze | topic | string | non |  | Topic Kafka d'origine | Data Engineering | Kafka CDC (Debezium -> PostgreSQL public.bookings) |
| bronze.bookings_cdc | Bronze | partition | int | non |  | Partition Kafka d'origine | Data Engineering | Kafka CDC (Debezium -> PostgreSQL public.bookings) |
| bronze.bookings_cdc | Bronze | offset | bigint | non |  | Offset Kafka du message | Data Engineering | Kafka CDC (Debezium -> PostgreSQL public.bookings) |
| bronze.bookings_cdc | Bronze | kafka_timestamp | timestamp | non |  | Horodatage du message cote Kafka | Data Engineering | Kafka CDC (Debezium -> PostgreSQL public.bookings) |
| bronze.bookings_cdc | Bronze | ingestion_ts | timestamp | non |  | Horodatage technique d'ingestion dans le lakehouse | Data Engineering | Kafka CDC (Debezium -> PostgreSQL public.bookings) |
| bronze.bookings_cdc | Bronze | source | string | non |  | Origine de la ligne (csv_history / cdc_kafka) | Data Engineering | Kafka CDC (Debezium -> PostgreSQL public.bookings) |
| silver.bookings | Silver | booking_id | bigint | non |  | Identifiant de la reservation (cle metier, PostgreSQL BIGSERIAL) | Data Engineering | Bronze (batch + CDC), unifie/deduplique/masque |
| silver.bookings | Silver | hotel_id | bigint | non |  | Identifiant de l'hotel (1 a 5) | Data Engineering | Bronze (batch + CDC), unifie/deduplique/masque |
| silver.bookings | Silver | room_type | string | non |  | Type de chambre (single/double/suite/family) | Data Engineering | Bronze (batch + CDC), unifie/deduplique/masque |
| silver.bookings | Silver | channel | string | non |  | Canal de vente (direct/booking/expedia/agence/telephone) | Data Engineering | Bronze (batch + CDC), unifie/deduplique/masque |
| silver.bookings | Silver | booking_date | date | non |  | Date a laquelle la reservation a ete passee | Data Engineering | Bronze (batch + CDC), unifie/deduplique/masque |
| silver.bookings | Silver | check_in | date | non |  | Date d'arrivee | Data Engineering | Bronze (batch + CDC), unifie/deduplique/masque |
| silver.bookings | Silver | check_out | date | non |  | Date de depart | Data Engineering | Bronze (batch + CDC), unifie/deduplique/masque |
| silver.bookings | Silver | nb_guests | bigint | non |  | Nombre de personnes | Data Engineering | Bronze (batch + CDC), unifie/deduplique/masque |
| silver.bookings | Silver | price_total | double | non |  | Montant total de la reservation (EUR) | Data Engineering | Bronze (batch + CDC), unifie/deduplique/masque |
| silver.bookings | Silver | status | string | non |  | Statut (confirmed/cancelled/checked_in/no_show) | Data Engineering | Bronze (batch + CDC), unifie/deduplique/masque |
| silver.bookings | Silver | updated_at | timestamp | non |  | Horodatage de derniere modification (source PostgreSQL) | Data Engineering | Bronze (batch + CDC), unifie/deduplique/masque |
| silver.bookings | Silver | _source | string | non |  | Origine de la ligne apres unification Silver (csv_history / cdc_kafka) | Data Engineering | Bronze (batch + CDC), unifie/deduplique/masque |
| silver.bookings | Silver | guest_name_hash | string | non |  | Hash SHA-256 sale du nom du client (pseudonymise, pas reversible) | Data Engineering | Bronze (batch + CDC), unifie/deduplique/masque |
| silver.bookings | Silver | guest_email_hash | string | non |  | Hash SHA-256 sale de l'email du client (pseudonymise, pas reversible) | Data Engineering | Bronze (batch + CDC), unifie/deduplique/masque |
| silver.bookings | Silver | guest_phone_hash | string | non |  | Hash SHA-256 sale du telephone du client (pseudonymise, pas reversible) | Data Engineering | Bronze (batch + CDC), unifie/deduplique/masque |
| silver.bookings | Silver | guest_email_domain | string | non |  | Domaine de l'email (ex: gmail.com), conserve en clair pour l'analyse par fournisseur | Data Engineering | Bronze (batch + CDC), unifie/deduplique/masque |
| gold.cube_bookings | Gold | booking_id | bigint | non |  | Identifiant de la reservation (cle metier, PostgreSQL BIGSERIAL) | Data Analytics | silver.bookings |
| gold.cube_bookings | Gold | hotel_id | bigint | non |  | Identifiant de l'hotel (1 a 5) | Data Analytics | silver.bookings |
| gold.cube_bookings | Gold | channel | string | non |  | Canal de vente (direct/booking/expedia/agence/telephone) | Data Analytics | silver.bookings |
| gold.cube_bookings | Gold | room_type | string | non |  | Type de chambre (single/double/suite/family) | Data Analytics | silver.bookings |
| gold.cube_bookings | Gold | booking_date | date | non |  | Date a laquelle la reservation a ete passee | Data Analytics | silver.bookings |
| gold.cube_bookings | Gold | check_in | date | non |  | Date d'arrivee | Data Analytics | silver.bookings |
| gold.cube_bookings | Gold | check_out | date | non |  | Date de depart | Data Analytics | silver.bookings |
| gold.cube_bookings | Gold | checkin_year | int | non |  | Annee de la date d'arrivee (dimension cube) | Data Analytics | silver.bookings |
| gold.cube_bookings | Gold | checkin_month | int | non |  | Mois de la date d'arrivee (dimension cube / feature ML) | Data Analytics | silver.bookings |
| gold.cube_bookings | Gold | checkin_year_month | string | non |  | Annee-mois de la date d'arrivee (ex: 2026-06) | Data Analytics | silver.bookings |
| gold.cube_bookings | Gold | nb_guests | bigint | non |  | Nombre de personnes | Data Analytics | silver.bookings |
| gold.cube_bookings | Gold | price_total | double | non |  | Montant total de la reservation (EUR) | Data Analytics | silver.bookings |
| gold.cube_bookings | Gold | nights | int | non |  | Nombre de nuits du sejour (check_out - check_in) | Data Analytics | silver.bookings |
| gold.cube_bookings | Gold | status | string | non |  | Statut (confirmed/cancelled/checked_in/no_show) | Data Analytics | silver.bookings |
| gold.cube_bookings | Gold | is_cancelled | int | non |  | 1 si la reservation est annulee, 0 sinon | Data Analytics | silver.bookings |
| gold.kpi_daily | Gold | date | date | non |  | Date de sejour (check-in) utilisee comme grain du KPI journalier | Data Analytics | gold.cube_bookings |
| gold.kpi_daily | Gold | hotel_id | bigint | non |  | Identifiant de l'hotel (1 a 5) | Data Analytics | gold.cube_bookings |
| gold.kpi_daily | Gold | channel | string | non |  | Canal de vente (direct/booking/expedia/agence/telephone) | Data Analytics | gold.cube_bookings |
| gold.kpi_daily | Gold | nb_reservations | bigint | non |  | Nombre de reservations sur le grain (date, hotel, canal) | Data Analytics | gold.cube_bookings |
| gold.kpi_daily | Gold | nb_annulations | bigint | non |  | Nombre de reservations annulees sur le grain | Data Analytics | gold.cube_bookings |
| gold.kpi_daily | Gold | taux_annulation | double | non |  | nb_annulations / nb_reservations | Data Analytics | gold.cube_bookings |
| gold.kpi_daily | Gold | revenu | double | non |  | Revenu total (hors reservations annulees) | Data Analytics | gold.cube_bookings |
| gold.kpi_daily | Gold | nuitees | bigint | non |  | Nombre total de nuitees vendues (hors annulees) | Data Analytics | gold.cube_bookings |
| gold.kpi_daily | Gold | adr | double | non |  | Average Daily Rate = revenu / nuitees | Data Analytics | gold.cube_bookings |
| gold.kpi_daily | Gold | capacite_hotel | int | non |  | Capacite (nombre de chambres) de l'hotel, configurable | Data Analytics | gold.cube_bookings |
| gold.kpi_daily | Gold | taux_occupation | double | non |  | nuitees / (capacite_hotel * jours) | Data Analytics | gold.cube_bookings |
| gold.features_ml | Gold / ML | booking_id | bigint | non |  | Identifiant de la reservation (cle metier, PostgreSQL BIGSERIAL) | Data Science | silver.bookings |
| gold.features_ml | Gold / ML | booking_date | date | non |  | Date a laquelle la reservation a ete passee | Data Science | silver.bookings |
| gold.features_ml | Gold / ML | lead_time_days | int | non |  | Delai en jours entre la reservation et l'arrivee (feature ML) | Data Science | silver.bookings |
| gold.features_ml | Gold / ML | nights | int | non |  | Nombre de nuits du sejour (check_out - check_in) | Data Science | silver.bookings |
| gold.features_ml | Gold / ML | price_per_night | double | non |  | Prix moyen par nuit (feature ML) | Data Science | silver.bookings |
| gold.features_ml | Gold / ML | price_total | double | non |  | Montant total de la reservation (EUR) | Data Science | silver.bookings |
| gold.features_ml | Gold / ML | channel | string | non |  | Canal de vente (direct/booking/expedia/agence/telephone) | Data Science | silver.bookings |
| gold.features_ml | Gold / ML | room_type | string | non |  | Type de chambre (single/double/suite/family) | Data Science | silver.bookings |
| gold.features_ml | Gold / ML | nb_guests | bigint | non |  | Nombre de personnes | Data Science | silver.bookings |
| gold.features_ml | Gold / ML | booking_month | int | non |  | Mois de la reservation (feature ML) | Data Science | silver.bookings |
| gold.features_ml | Gold / ML | booking_dow | int | non |  | Jour de la semaine de la reservation (feature ML) | Data Science | silver.bookings |
| gold.features_ml | Gold / ML | checkin_month | int | non |  | Mois de la date d'arrivee (dimension cube / feature ML) | Data Science | silver.bookings |
| gold.features_ml | Gold / ML | is_cancelled | int | non |  | 1 si la reservation est annulee, 0 sinon | Data Science | silver.bookings |
| gold.features_ml | Gold / ML | is_resolved | boolean | non |  | True si l'issue de la reservation est connue (annulee/terminee), False si future (a scorer) | Data Science | silver.bookings |
| gold.predictions | Gold / ML | booking_id | bigint | non |  | Identifiant de la reservation (cle metier, PostgreSQL BIGSERIAL) | Data Science | gold.features_ml + modele MLflow 'cancellation_model' |
| gold.predictions | Gold / ML | probabilite_annulation | double | non |  | Probabilite predite d'annulation (modele cancellation_model) | Data Science | gold.features_ml + modele MLflow 'cancellation_model' |
| gold.predictions | Gold / ML | prediction_annulation | int | non |  | Classe predite (0/1) au seuil par defaut du modele | Data Science | gold.features_ml + modele MLflow 'cancellation_model' |
| gold.predictions | Gold / ML | model_version | string | non |  | Version du modele MLflow utilisee pour le scoring | Data Science | gold.features_ml + modele MLflow 'cancellation_model' |
| gold.predictions | Gold / ML | scored_at | timestamp | non |  | Horodatage du scoring | Data Science | gold.features_ml + modele MLflow 'cancellation_model' |
