-- Remove older multi-day track snapshots per event_id in eonet_events_stream
DELETE FROM eonet_events_stream a
USING eonet_events_stream b
WHERE a.event_id = b.event_id
  AND a.ingested_at_utc < b.ingested_at_utc;
