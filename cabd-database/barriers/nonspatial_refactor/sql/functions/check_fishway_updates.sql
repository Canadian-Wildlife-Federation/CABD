-- Read-only checks for staged fishway updates.
--
-- Returns one row per problem found. Used by `cabd-updates check --feature
-- fishways`. The publisher also uses these rules to block unsafe rows.
--
-- include_staged_sources:
--   true  (preview) - data sources staged in cabd.data_source_updates count
--                     as available because publish inserts them first.
--   false (publish) - only cabd.data_source counts.

CREATE OR REPLACE FUNCTION cabd.check_fishway_updates(
  staging_table          regclass DEFAULT 'cabd.fishway_updates'::regclass,
  include_staged_sources boolean  DEFAULT true
)
RETURNS TABLE (
  id                   integer,
  cabd_id              uuid,
  entry_classification text,
  processing_status    text,
  severity             text,
  issue_code           text,
  issue                text
)
LANGUAGE plpgsql
STABLE
AS $$
BEGIN
  RETURN QUERY EXECUTE format($q$
    WITH u AS (
      SELECT
        s.id,
        s.cabd_id,
        s.dam_id,
        s.entry_classification::text AS entry_classification,
        s.processing_status::text    AS processing_status,
        s.submitted_on,
        s.data_source_short_name,
        s.latitude,
        s.longitude
      FROM %1$s s
    ),
    -- CABD IDs being added by new-feature rows in this staging batch.
    staged_new AS (
      SELECT DISTINCT u.cabd_id
      FROM u
      WHERE u.entry_classification = 'new feature'
        AND u.cabd_id IS NOT NULL
    ),
    issues (id, severity, issue_code, issue) AS (

      SELECT u.id, 'block', 'invalid_entry_classification',
             'entry_classification must be one of: new feature, modify feature, delete feature'
      FROM u
      WHERE u.entry_classification IS NULL
         OR u.entry_classification NOT IN (
           'new feature', 'modify feature', 'delete feature'
         )

      UNION ALL

      SELECT u.id, 'block', 'missing_submitted_on',
             'submitted_on is required to determine update ordering.'
      FROM u
      WHERE u.submitted_on IS NULL

      UNION ALL

      SELECT u.id, 'block', 'paired_missing_submitted_on',
             'A paired delete/modify update for this feature has no submitted_on, so update ordering cannot be determined.'
      FROM u
      WHERE u.submitted_on IS NOT NULL
        AND u.entry_classification IN ('modify feature', 'delete feature')
        AND EXISTS (
          SELECT 1 FROM u o
          WHERE o.cabd_id = u.cabd_id
            AND o.id <> u.id
            AND o.submitted_on IS NULL
            AND o.entry_classification IN ('modify feature', 'delete feature')
            AND o.entry_classification <> u.entry_classification
        )

      UNION ALL

      SELECT u.id, 'block', 'delete_then_modify',
             'A feature is marked for deletion but has been modified by a subsequent update.'
      FROM u
      WHERE (
              u.entry_classification = 'delete feature'
              AND EXISTS (
                SELECT 1 FROM u m
                WHERE m.cabd_id = u.cabd_id
                  AND m.entry_classification = 'modify feature'
                  AND m.submitted_on > u.submitted_on
              )
            )
         OR (
              u.entry_classification = 'modify feature'
              AND EXISTS (
                SELECT 1 FROM u d
                WHERE d.cabd_id = u.cabd_id
                  AND d.entry_classification = 'delete feature'
                  AND u.submitted_on > d.submitted_on
              )
            )

      UNION ALL

      SELECT u.id, 'block', 'missing_data_source',
             'data source ' || coalesce(quote_literal(u.data_source_short_name), '(blank)')
               || ' not found in cabd.data_source'
      FROM u
      WHERE u.entry_classification IN ('new feature', 'modify feature')
        AND NOT EXISTS (
          SELECT 1 FROM cabd.data_source ds
          WHERE lower(ds.name) = lower(btrim(u.data_source_short_name))
        )
        AND NOT (
          $1
          AND EXISTS (
            SELECT 1 FROM cabd.data_source_updates dsu
            WHERE lower(dsu.name) = lower(btrim(u.data_source_short_name))
          )
        )

      UNION ALL

      SELECT u.id, 'block', 'missing_dam',
             'dam_id ' || coalesce(u.dam_id::text, '(blank)')
               || ' not found in dams.dams'
      FROM u
      WHERE u.entry_classification IN ('new feature', 'modify feature')
        AND u.dam_id IS NOT NULL
        AND NOT EXISTS (
          SELECT 1 FROM dams.dams d WHERE d.cabd_id = u.dam_id
        )

      UNION ALL

      SELECT u.id, 'block', 'feature_not_found',
             'cabd_id ' || coalesce(u.cabd_id::text, '(blank)')
               || ' not found in fishways.fishways or in a staged new feature'
      FROM u
      WHERE u.entry_classification IN ('modify feature', 'delete feature')
        AND (
          u.cabd_id IS NULL
          OR (
            NOT EXISTS (
              SELECT 1 FROM fishways.fishways f WHERE f.cabd_id = u.cabd_id
            )
            AND NOT EXISTS (
              SELECT 1 FROM staged_new n WHERE n.cabd_id = u.cabd_id
            )
          )
        )

      UNION ALL

      SELECT u.id, 'info', 'waiting_on_new_feature',
             'cabd_id ' || u.cabd_id::text
               || ' is staged as a new feature; this update publishes after the new feature does.'
      FROM u
      WHERE u.entry_classification IN ('modify feature', 'delete feature')
        AND NOT EXISTS (
          SELECT 1 FROM fishways.fishways f WHERE f.cabd_id = u.cabd_id
        )
        AND EXISTS (
          SELECT 1 FROM staged_new n WHERE n.cabd_id = u.cabd_id
        )

      UNION ALL

      SELECT u.id, 'block', 'new_feature_exists',
             'cabd_id ' || u.cabd_id::text
               || ' already exists in fishways.fishways'
      FROM u
      WHERE u.entry_classification = 'new feature'
        AND EXISTS (
          SELECT 1 FROM fishways.fishways f WHERE f.cabd_id = u.cabd_id
        )

      UNION ALL

        SELECT u.id, 'block', 'duplicate_new_feature_id',
               'Multiple new-feature rows share the same cabd_id.'
        FROM u
        WHERE u.entry_classification = 'new feature' AND u.cabd_id IS NOT NULL
          AND EXISTS (SELECT 1 FROM u o WHERE o.cabd_id = u.cabd_id
                      AND o.id <> u.id AND o.entry_classification = 'new feature')
        UNION ALL
        SELECT r.id, 'info', 'deferred',
               'An earlier modify/delete for this feature publishes first.'
        FROM (
          SELECT u.id, row_number() OVER
            (PARTITION BY u.cabd_id ORDER BY u.submitted_on, u.id) rn
          FROM u WHERE u.processing_status = 'ready'
            AND u.entry_classification IN ('modify feature','delete feature')
        ) r WHERE r.rn > 1
        UNION ALL
      SELECT u.id, 'block', 'new_feature_missing_coordinates',
             'new feature requires latitude and longitude'
      FROM u
      WHERE u.entry_classification = 'new feature'
        AND (u.latitude IS NULL OR u.longitude IS NULL)
    )
    SELECT
      u.id,
      u.cabd_id,
      u.entry_classification,
      u.processing_status,
      i.severity,
      i.issue_code,
      i.issue
    FROM issues i
    JOIN u ON u.id = i.id
    ORDER BY u.id, i.severity, i.issue_code
  $q$, staging_table)
  USING include_staged_sources;
END;
$$;
