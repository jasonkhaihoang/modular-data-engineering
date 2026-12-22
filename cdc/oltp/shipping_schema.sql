-- Shipping OLTP source tables (Postgres 16, logical replication / pgoutput).
-- Column names, order and types mirror the shipping ODCS source contract
-- (src/shipping/contracts/specs/source_container_events.yaml) so the Debezium
-- Avro schema registered in Apicurio aligns field-for-field with the contract.
-- ISO timestamp columns are TEXT for the local demo tables; production OLTP
-- uses timestamptz (Avro logical timestamp) and the contract type becomes
-- `timestamp` accordingly.

CREATE TABLE IF NOT EXISTS vessels (
    vessel_id    TEXT PRIMARY KEY,
    imo          TEXT NOT NULL,
    capacity_teu INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS voyages (
    voyage_id   TEXT PRIMARY KEY,
    vessel_id   TEXT NOT NULL,
    origin      TEXT NOT NULL,
    dest        TEXT NOT NULL,
    dep_planned TEXT NOT NULL,
    dep_actual  TEXT NOT NULL,
    arr_planned TEXT NOT NULL,
    arr_actual  TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS container_events (
    event_id     TEXT PRIMARY KEY,
    container_id TEXT NOT NULL,
    voyage_id    TEXT NOT NULL,
    port         TEXT NOT NULL,
    event_type   TEXT NOT NULL,
    event_time   TEXT NOT NULL,
    teu          INTEGER NOT NULL
);

-- Debezium pgoutput reads tables through a publication (connector uses
-- publication.name=shipping_publication; filtered autocreate also works).
DROP PUBLICATION IF EXISTS shipping_publication;
CREATE PUBLICATION shipping_publication FOR TABLE vessels, voyages, container_events;
