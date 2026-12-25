-- Registracija čvorova Citus klastera i šeme serving sloja.
-- Skripta je idempotentna i može se pokrenuti više puta.

SELECT citus_set_coordinator_host('citus-coordinator', 5432);
SELECT citus_add_node('citus-worker1', 5432);
SELECT citus_add_node('citus-worker2', 5432);

CREATE SCHEMA IF NOT EXISTS realtime;
CREATE SCHEMA IF NOT EXISTS marts;
COMMENT ON SCHEMA realtime IS 'Rezultati stream upita S1-S5 (Spark Structured Streaming)';
COMMENT ON SCHEMA marts    IS 'Rezultati batch upita B1-B10 (export iz Gold zone)';

-- S1: linije sa najvećim prosečnim brojem prijavljenih kašnjenja, klizni prozor 15 min / korak 1 min
CREATE TABLE IF NOT EXISTS realtime.s1_route_delays_15m (
    route_id        text        NOT NULL,
    window_start    timestamptz NOT NULL,
    window_end      timestamptz NOT NULL,
    delayed_events  integer     NOT NULL,            -- prijavljena kašnjenja (voz-stanica)
    delays_per_min  double precision,                -- prosečan broj kašnjenja po minutu
    delayed_trips   integer     NOT NULL,            -- broj vozova koji kasne
    avg_delay_sec   double precision,
    max_delay_sec   double precision,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (route_id, window_start)
);

-- S2: stanice sa najviše aktivnih servisnih obaveštenja, klizni prozor 30 min
CREATE TABLE IF NOT EXISTS realtime.s2_station_alerts_30m (
    complex_id      integer     NOT NULL,
    window_start    timestamptz NOT NULL,
    window_end      timestamptz NOT NULL,
    station_name    text,
    borough         text,
    active_alerts   integer     NOT NULL,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (complex_id, window_start)
);

-- S3: epizode kašnjenja, session prozor (gap 5 min). Epizoda = period u kom jedan voz
-- neprekidno kasni; prosečno trajanje po liniji računa se nad ovom tabelom.
CREATE TABLE IF NOT EXISTS realtime.s3_delay_episodes (
    route_id        text        NOT NULL,
    trip_id         text        NOT NULL,
    episode_start   timestamptz NOT NULL,
    episode_end     timestamptz NOT NULL,
    duration_sec    double precision NOT NULL,
    delayed_events  integer     NOT NULL,
    max_delay_sec   double precision,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (route_id, trip_id, episode_start)
);

-- S4: promene očekivanog vremena dolaska po liniji, klizni prozor 15 min
CREATE TABLE IF NOT EXISTS realtime.s4_route_eta_changes_15m (
    route_id        text        NOT NULL,
    window_start    timestamptz NOT NULL,
    window_end      timestamptz NOT NULL,
    eta_changes     integer     NOT NULL,
    trips           integer     NOT NULL,
    avg_change_sec  double precision,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (route_id, window_start)
);

-- S5: uticaj kašnjenja na putnike (stream-static join sa avg_station_hour)
CREATE TABLE IF NOT EXISTS realtime.s5_station_impact_15m (
    complex_id      integer     NOT NULL,
    window_start    timestamptz NOT NULL,
    window_end      timestamptz NOT NULL,
    station_name    text,
    borough         text,
    delayed_events  integer     NOT NULL,
    delayed_trips   integer     NOT NULL,
    avg_delay_sec   double precision,
    avg_ridership   double precision,                -- iz Gold tabele avg_station_hour
    impact_score    double precision,                -- delayed_trips * avg_ridership
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (complex_id, window_start)
);

-- Distribucija tabela po ključu (samo ako tabela još nije distribuirana).
SELECT create_distributed_table(t.rel, t.col)
FROM (VALUES
        ('realtime.s1_route_delays_15m',      'route_id'),
        ('realtime.s2_station_alerts_30m',    'complex_id'),
        ('realtime.s3_delay_episodes',        'route_id'),
        ('realtime.s4_route_eta_changes_15m', 'route_id'),
        ('realtime.s5_station_impact_15m',    'complex_id')
     ) AS t(rel, col)
WHERE NOT EXISTS (
    SELECT 1 FROM pg_dist_partition p WHERE p.logicalrelid = t.rel::regclass
);

-- Table čitaju samo najnovije prozore.
CREATE INDEX IF NOT EXISTS s1_window_end ON realtime.s1_route_delays_15m (window_end);
CREATE INDEX IF NOT EXISTS s2_window_end ON realtime.s2_station_alerts_30m (window_end);
CREATE INDEX IF NOT EXISTS s3_episode_end ON realtime.s3_delay_episodes (episode_end);
CREATE INDEX IF NOT EXISTS s4_window_end ON realtime.s4_route_eta_changes_15m (window_end);
CREATE INDEX IF NOT EXISTS s5_window_end ON realtime.s5_station_impact_15m (window_end);

SELECT nodename, nodeport, noderole, isactive FROM pg_dist_node ORDER BY nodeid;
SELECT logicalrelid AS tabela, column_to_column_name(logicalrelid, partkey) AS kljuc
FROM pg_dist_partition ORDER BY 1;
