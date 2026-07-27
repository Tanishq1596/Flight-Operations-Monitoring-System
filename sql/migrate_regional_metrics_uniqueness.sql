BEGIN;

DELETE FROM regional_airspace_metrics older
USING regional_airspace_metrics newer
WHERE older.ctid < newer.ctid
  AND older.window_start = newer.window_start
  AND older.window_end = newer.window_end
  AND older.region_id = newer.region_id;

CREATE UNIQUE INDEX IF NOT EXISTS regional_airspace_metrics_window_region_key
    ON regional_airspace_metrics (window_start, window_end, region_id);

COMMIT;
