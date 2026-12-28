-- Table source pour la capture de changement de données (CDC) via Debezium.
-- Execute automatiquement au premier demarrage de PostgreSQL (volume vide).
--
-- booking_id est genere par la base ; CHECK limite les statuts autorises ;
-- updated_at sert a retrouver la derniere version d'une reservation.
CREATE TABLE IF NOT EXISTS public.bookings (
    booking_id    BIGSERIAL PRIMARY KEY,
    hotel_id      INTEGER NOT NULL,
    guest_name    VARCHAR(255) NOT NULL,   -- PII : identité du client
    guest_email   VARCHAR(255) NOT NULL,   -- PII : coordonnée du client
    guest_phone   VARCHAR(50),             -- PII : coordonnée du client
    room_type     VARCHAR(50) NOT NULL,
    channel       VARCHAR(50) NOT NULL,
    booking_date  DATE NOT NULL,
    check_in      DATE NOT NULL,
    check_out     DATE NOT NULL,
    nb_guests     INTEGER NOT NULL DEFAULT 1,
    price_total   NUMERIC(10,2) NOT NULL,
    status        VARCHAR(20) NOT NULL DEFAULT 'confirmed'
                  CHECK (status IN ('confirmed', 'cancelled', 'checked_in', 'no_show')),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- REPLICA IDENTITY FULL : nécessaire pour que Debezium capture l'état complet
-- (avant/après) des lignes mises à jour ou supprimées, pas seulement la clé primaire.
ALTER TABLE public.bookings REPLICA IDENTITY FULL;
