-- Roles de securite pour le schema analytics (Gold expose en SQL).
--
-- admin   : plein acces sur analytics (c'est le role dont herite l'utilisateur
--           "hotel" utilise par export_gold.py pour (re)creer les tables).
-- analyst : lecture seule sur analytics UNIQUEMENT. Utilise par Superset
--           (Grafana utilise grafana_monitor). N'a AUCUN acces a public.bookings (PII en clair) : ni
--           GRANT explicite, ni heritage de privileges par defaut sur public.
--
-- Idempotent : peut etre rejoue sans erreur (sert aussi de script d'init pour
-- un volume Postgres neuf, voir docker-compose.yml).

-- --- 1. Creation des roles, seulement s'ils n'existent pas ---
-- Mots de passe de demo : a changer hors usage local.
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'analyst') THEN
        CREATE ROLE analyst LOGIN PASSWORD 'analyst_demo_pw';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'admin') THEN
        CREATE ROLE admin LOGIN PASSWORD 'admin_demo_pw';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'grafana_monitor') THEN
        CREATE ROLE grafana_monitor LOGIN PASSWORD 'grafana_demo_pw';
    END IF;
END
$$;

-- --- 2. Schema des tables Gold exportees ---
CREATE SCHEMA IF NOT EXISTS analytics AUTHORIZATION hotel;

-- admin : plein acces sur analytics, y compris sur les tables pas encore creees
GRANT ALL PRIVILEGES ON SCHEMA analytics TO admin;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA analytics TO admin;
ALTER DEFAULT PRIVILEGES FOR ROLE hotel IN SCHEMA analytics GRANT ALL ON TABLES TO admin;
GRANT admin TO hotel;

-- analyst : lecture seule sur analytics, y compris sur les tables pas encore creees
GRANT USAGE ON SCHEMA analytics TO analyst;
GRANT SELECT ON ALL TABLES IN SCHEMA analytics TO analyst;
ALTER DEFAULT PRIVILEGES FOR ROLE hotel IN SCHEMA analytics GRANT SELECT ON TABLES TO analyst;

-- Defense en profondeur : aucun acces de analyst au schema public (PII)
REVOKE ALL ON SCHEMA public FROM analyst;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM analyst;

-- grafana_monitor : utilise par le dashboard Grafana "Monitoring temps reel".
-- Il DOIT lire public.bookings (created_at/updated_at/status en quasi temps
-- reel), mais bookings contient des colonnes PII (guest_name, guest_email,
-- guest_phone). On accorde donc un GRANT SELECT colonne par colonne,
-- explicitement sans les colonnes PII : meme si une requete du dashboard est
-- modifiee par erreur pour faire un "SELECT *", Postgres refusera de lire
-- les colonnes PII (erreur de permission), ce n'est pas qu'une convention
-- cote requete.
GRANT USAGE ON SCHEMA public TO grafana_monitor;
GRANT SELECT (
    booking_id, hotel_id, room_type, channel, booking_date,
    check_in, check_out, nb_guests, price_total, status, updated_at
) ON public.bookings TO grafana_monitor;
