-- Publish waterfalls from a staging table into live tables.
-- Pattern:
--   1) snapshot the "ready" rows to process (by staging PK id)
--   2) apply all changes using only that snapshot
--   3) delete successfully processed rows from staging
--
-- Assumptions about staging table:
--   - Has integer PK column named "id" (as per your current cabd.waterfall_updates loader)
--   - Has cabd_id (uuid), entry_classification, processing_status, latitude/longitude, data_source_short_name, etc.
--
-- Includes waterfall attributes, provenance and finalization.
-- Processes one round of updates per call.

DROP FUNCTION IF EXISTS cabd.publish_waterfall_updates(regclass);

CREATE OR REPLACE FUNCTION cabd.publish_waterfall_updates(staging_table regclass)
RETURNS integer
LANGUAGE plpgsql
AS $$
DECLARE
  deleted_from_staging integer := 0;
BEGIN
  -- Ensure required columns exist (safe no-ops if they already do)
  EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS data_source uuid', staging_table);
  EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS blocked_reason text', staging_table);
  EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS blocked_at timestamptz', staging_table);
  EXECUTE format('ALTER TABLE %s ADD COLUMN IF NOT EXISTS blocked_check text', staging_table);

  -- Retry only blocks created by the shared check gate on previous runs.
  EXECUTE format($q$
    UPDATE %s SET processing_status='ready', blocked_reason=NULL,
                  blocked_at=NULL, blocked_check=NULL
    WHERE processing_status='blocked' AND blocked_check IS NOT NULL
  $q$, staging_table);

  -- Normalize submission timestamps before checking for ordered conflicts.
  BEGIN
    EXECUTE format('ALTER TABLE %s ALTER COLUMN submitted_on TYPE timestamptz USING submitted_on::timestamptz', staging_table);
  EXCEPTION WHEN others THEN
    NULL;
  END;

  -- Retry rows blocked only because their data source was previously missing.
  EXECUTE format($q$
    UPDATE %s
    SET processing_status = 'ready',
        blocked_reason = NULL,
        blocked_at = NULL
    WHERE processing_status = 'blocked'
      AND blocked_reason = 'missing data source in cabd.data_source'
  $q$, staging_table);

  -- Retry timestamp blocks after a missing submitted_on value is corrected.
  EXECUTE format($q$
    UPDATE %s
    SET processing_status = 'ready',
        blocked_reason = NULL,
        blocked_at = NULL
    WHERE processing_status = 'blocked'
      AND blocked_reason = 'submitted_on is required to determine update ordering.'
      AND submitted_on IS NOT NULL
  $q$, staging_table);

  -- A missing timestamp prevents safe ordering; also block its paired action.
  EXECUTE format($q$
    UPDATE %1$s u
    SET processing_status = 'blocked',
        blocked_reason = 'submitted_on is required to determine update ordering.',
        blocked_at = now()
    WHERE u.processing_status IS DISTINCT FROM 'blocked'
      AND (
        u.submitted_on IS NULL
        OR (
          u.entry_classification = 'delete feature'
          AND EXISTS (
            SELECT 1
            FROM %1$s m
            WHERE m.cabd_id = u.cabd_id
              AND m.entry_classification = 'modify feature'
              AND m.submitted_on IS NULL
          )
        )
        OR (
          u.entry_classification = 'modify feature'
          AND EXISTS (
            SELECT 1
            FROM %1$s d
            WHERE d.cabd_id = u.cabd_id
              AND d.entry_classification = 'delete feature'
              AND d.submitted_on IS NULL
          )
        )
      )
  $q$, staging_table);

  -- A later modification makes both the delete and modification unsafe to publish.
  EXECUTE format($q$
    UPDATE %1$s u
    SET processing_status = 'blocked',
        blocked_reason = 'A feature is marked for deletion but has been modified by a subsequent update.',
        blocked_at = now()
    WHERE u.processing_status IS DISTINCT FROM 'blocked'
      AND (
        (
          u.entry_classification = 'delete feature'
          AND EXISTS (
            SELECT 1
            FROM %1$s m
            WHERE m.cabd_id = u.cabd_id
              AND m.entry_classification = 'modify feature'
              AND m.submitted_on > u.submitted_on
          )
        ) OR (
          u.entry_classification = 'modify feature'
          AND EXISTS (
            SELECT 1
            FROM %1$s d
            WHERE d.cabd_id = u.cabd_id
              AND d.entry_classification = 'delete feature'
              AND u.submitted_on > d.submitted_on
          )
        )
      )
  $q$, staging_table);

  -- Apply read-only waterfall checks as a safety gate before publishing.
  -- In particular, prevent new-feature conflicts and missing target IDs from
  -- being silently treated as successful publications.
  EXECUTE format($q$
    UPDATE %1$s u
    SET processing_status = 'blocked',
        blocked_reason = c.issues,
        blocked_check = c.codes,
        blocked_at = now()
    FROM (
      SELECT id, string_agg(issue, '; ' ORDER BY issue_code) AS issues,
             string_agg(issue_code, ',' ORDER BY issue_code) AS codes
      FROM cabd.check_waterfall_updates(%1$L::regclass, false)
      WHERE severity = 'block'
      GROUP BY id
    ) c
    WHERE u.id = c.id AND u.processing_status = 'ready'
  $q$, staging_table);

  -- A staged new waterfall must publish before subsequent modifications.
  EXECUTE format($q$
    UPDATE %1$s u SET processing_status='wait'
    WHERE u.processing_status='ready'
      AND EXISTS (
        SELECT 1 FROM cabd.check_waterfall_updates(%1$L::regclass, false) c
        WHERE c.id=u.id AND c.issue_code='waiting_on_new_feature'
      )
  $q$, staging_table);

  -- Publish one modify/delete action per feature in submission order.
  EXECUTE format($q$
    WITH ranked AS (
      SELECT id, row_number() OVER (
        PARTITION BY cabd_id ORDER BY submitted_on ASC NULLS LAST, id ASC
      ) AS rn
      FROM %s WHERE processing_status='ready'
        AND entry_classification IN ('modify feature','delete feature')
    )
    UPDATE %s u SET processing_status='wait'
    FROM ranked r WHERE r.id=u.id AND r.rn>1
  $q$, staging_table, staging_table);

  -- Snapshot "ready" rows at start of run
  CREATE TEMP TABLE _wf_ready (id integer PRIMARY KEY) ON COMMIT DROP;
  EXECUTE format($q$
    INSERT INTO _wf_ready (id)
    SELECT id
    FROM %s
    WHERE processing_status = 'ready'
  $q$, staging_table);

  IF NOT EXISTS (SELECT 1 FROM _wf_ready) THEN
    EXECUTE format('UPDATE %s SET processing_status = ''ready'' WHERE processing_status = ''wait''', staging_table);
    PERFORM cabd.finalize_waterfall_attributes();
    RETURN 0;
  END IF;

  -- Resolve data sources for just these ready rows
  EXECUTE format($q$
    UPDATE %s u
    SET data_source = ds.id
    FROM cabd.data_source ds
    WHERE u.id IN (SELECT id FROM _wf_ready)
      AND lower(ds.name) = lower(btrim(u.data_source_short_name))
  $q$, staging_table);

  -- BLOCK rows that have a missing referenced data source
  EXECUTE format($q$
    UPDATE %s
    SET
      processing_status = 'blocked',
      blocked_reason = 'missing data source in cabd.data_source',
      blocked_at = now()
    WHERE id IN (SELECT id FROM _wf_ready)
      AND processing_status = 'ready'
      AND data_source IS NULL
  $q$, staging_table);

  -- Identify publishable rows: still ready AND data_source resolved
  CREATE TEMP TABLE _wf_publishable (id integer PRIMARY KEY) ON COMMIT DROP;
  EXECUTE format($q$
    INSERT INTO _wf_publishable (id)
    SELECT u.id
    FROM %s u
    JOIN _wf_ready r ON r.id = u.id
    WHERE u.processing_status = 'ready'
      AND u.data_source IS NOT NULL
  $q$, staging_table);

  -- If nothing publishable, do nothing (keep unresolved rows in staging)
  IF NOT EXISTS (SELECT 1 FROM _wf_publishable) THEN
    EXECUTE format('UPDATE %s SET processing_status = ''ready'' WHERE processing_status = ''wait''', staging_table);
    PERFORM cabd.finalize_waterfall_attributes();
    RETURN 0;
  END IF;

  ---------------------------------------------------------------------------
  -- DELETE FEATURES (publishable only)
  ---------------------------------------------------------------------------
  EXECUTE format($q$
    DELETE FROM waterfalls.waterfalls_attribute_source
    WHERE cabd_id IN (
      SELECT u.cabd_id
      FROM %s u
      JOIN _wf_publishable p ON p.id = u.id
      WHERE u.entry_classification = 'delete feature'
    )
  $q$, staging_table);

  EXECUTE format($q$
    DELETE FROM waterfalls.waterfalls_feature_source
    WHERE cabd_id IN (
      SELECT u.cabd_id
      FROM %s u
      JOIN _wf_publishable p ON p.id = u.id
      WHERE u.entry_classification = 'delete feature'
    )
  $q$, staging_table);

  EXECUTE format($q$
    DELETE FROM waterfalls.waterfalls
    WHERE cabd_id IN (
      SELECT u.cabd_id
      FROM %s u
      JOIN _wf_publishable p ON p.id = u.id
      WHERE u.entry_classification = 'delete feature'
    )
  $q$, staging_table);

  ---------------------------------------------------------------------------
  -- INSERT NEW FEATURES (publishable only)
  ---------------------------------------------------------------------------
  EXECUTE format($q$
    INSERT INTO waterfalls.waterfalls (cabd_id, province_territory_code, original_point, snapped_point)
    SELECT
      u.cabd_id,
      u.province_territory_code,
      ST_SetSRID(ST_MakePoint(u.longitude::float, u.latitude::float), 4617),
      ST_SetSRID(ST_MakePoint(u.longitude::float, u.latitude::float), 4617)
    FROM %s u
    JOIN _wf_publishable p ON p.id = u.id
    WHERE u.entry_classification = 'new feature'
      AND u.latitude IS NOT NULL
      AND u.longitude IS NOT NULL
    ON CONFLICT (cabd_id) DO NOTHING
  $q$, staging_table);

  ---------------------------------------------------------------------------
  -- ENSURE SOURCE TRACKING ROWS EXIST (publishable only)
  ---------------------------------------------------------------------------
  EXECUTE format($q$
    INSERT INTO waterfalls.waterfalls_attribute_source (cabd_id)
    SELECT DISTINCT u.cabd_id
    FROM %s u
    JOIN _wf_publishable p ON p.id = u.id
    WHERE u.entry_classification IN ('new feature', 'modify feature')
    ON CONFLICT (cabd_id) DO NOTHING
  $q$, staging_table);

  EXECUTE format($q$
    INSERT INTO waterfalls.waterfalls_feature_source (cabd_id, datasource_id)
    SELECT DISTINCT u.cabd_id, u.data_source
    FROM %s u
    JOIN _wf_publishable p ON p.id = u.id
    WHERE u.entry_classification IN ('new feature', 'modify feature')
      AND u.data_source IS NOT NULL
    ON CONFLICT DO NOTHING
  $q$, staging_table);

  ---------------------------------------------------------------------------
  -- ATTRIBUTE PROVENANCE: compare against live values BEFORE overwriting them.
  ---------------------------------------------------------------------------
  EXECUTE format($q$
    UPDATE waterfalls.waterfalls_attribute_source a
    SET
      fall_name_en_ds = CASE WHEN u.fall_name_en IS NOT NULL AND u.fall_name_en IS DISTINCT FROM w.fall_name_en
        THEN u.data_source ELSE a.fall_name_en_ds END,
      fall_name_fr_ds = CASE WHEN u.fall_name_fr IS NOT NULL AND u.fall_name_fr IS DISTINCT FROM w.fall_name_fr
        THEN u.data_source ELSE a.fall_name_fr_ds END,
      fall_name_2_en_ds = CASE WHEN u.fall_name_2_en IS NOT NULL AND u.fall_name_2_en IS DISTINCT FROM w.fall_name_2_en
        THEN u.data_source ELSE a.fall_name_2_en_ds END,
      fall_name_2_fr_ds = CASE WHEN u.fall_name_2_fr IS NOT NULL AND u.fall_name_2_fr IS DISTINCT FROM w.fall_name_2_fr
        THEN u.data_source ELSE a.fall_name_2_fr_ds END,
      original_point_ds = CASE
        WHEN u.latitude IS NOT NULL AND u.longitude IS NOT NULL
         AND (u.entry_classification = 'new feature'
              OR ST_SetSRID(ST_MakePoint(u.longitude::float, u.latitude::float), 4617)
                 IS DISTINCT FROM w.original_point)
        THEN u.data_source ELSE a.original_point_ds END,
      waterbody_name_en_ds = CASE WHEN u.waterbody_name_en IS NOT NULL AND u.waterbody_name_en IS DISTINCT FROM w.waterbody_name_en
        THEN u.data_source ELSE a.waterbody_name_en_ds END,
      waterbody_name_fr_ds = CASE WHEN u.waterbody_name_fr IS NOT NULL AND u.waterbody_name_fr IS DISTINCT FROM w.waterbody_name_fr
        THEN u.data_source ELSE a.waterbody_name_fr_ds END,
      fall_height_m_ds = CASE WHEN u.fall_height_m IS NOT NULL AND u.fall_height_m IS DISTINCT FROM w.fall_height_m
        THEN u.data_source ELSE a.fall_height_m_ds END,
      comments_ds = CASE WHEN u.comments IS NOT NULL AND u.comments IS DISTINCT FROM w.comments
        THEN u.data_source ELSE a.comments_ds END,
      passability_status_code_ds = CASE WHEN u.passability_status_code IS NOT NULL AND u.passability_status_code IS DISTINCT FROM w.passability_status_code
        THEN u.data_source ELSE a.passability_status_code_ds END,
      waterfall_type_code_ds = CASE WHEN u.waterfall_type_code IS NOT NULL AND u.waterfall_type_code IS DISTINCT FROM w.waterfall_type_code
        THEN u.data_source ELSE a.waterfall_type_code_ds END,
      passability_status_note_ds = CASE WHEN u.passability_status_note IS NOT NULL AND u.passability_status_note IS DISTINCT FROM w.passability_status_note
        THEN u.data_source ELSE a.passability_status_note_ds END
    FROM waterfalls.waterfalls w, %s u
    WHERE a.cabd_id = w.cabd_id AND a.cabd_id = u.cabd_id
      AND u.id IN (SELECT id FROM _wf_publishable)
      AND u.entry_classification IN ('new feature','modify feature')
  $q$, staging_table);

  ---------------------------------------------------------------------------
  -- MODIFY FEATURES: MOVE GEOMETRY IF PROVIDED (publishable only)
  ---------------------------------------------------------------------------
  EXECUTE format($q$
    UPDATE waterfalls.waterfalls w
    SET
      original_point = ST_SetSRID(ST_MakePoint(u.longitude::float, u.latitude::float), 4617),
      snapped_point  = ST_SetSRID(ST_MakePoint(u.longitude::float, u.latitude::float), 4617)
    FROM %s u
    JOIN _wf_publishable p ON p.id = u.id
    WHERE u.entry_classification = 'modify feature'
      AND u.latitude IS NOT NULL
      AND u.longitude IS NOT NULL
      AND w.cabd_id = u.cabd_id
  $q$, staging_table);

  ---------------------------------------------------------------------------
  -- LIVE ATTRIBUTES: new and modify, non-NULL changed values only.
  ---------------------------------------------------------------------------
  EXECUTE format($q$
    UPDATE waterfalls.waterfalls w
    SET
      fall_name_en = CASE WHEN u.fall_name_en IS NOT NULL AND u.fall_name_en IS DISTINCT FROM w.fall_name_en
        THEN u.fall_name_en ELSE w.fall_name_en END,
      fall_name_fr = CASE WHEN u.fall_name_fr IS NOT NULL AND u.fall_name_fr IS DISTINCT FROM w.fall_name_fr
        THEN u.fall_name_fr ELSE w.fall_name_fr END,
      fall_name_2_en = CASE WHEN u.fall_name_2_en IS NOT NULL AND u.fall_name_2_en IS DISTINCT FROM w.fall_name_2_en
        THEN u.fall_name_2_en ELSE w.fall_name_2_en END,
      fall_name_2_fr = CASE WHEN u.fall_name_2_fr IS NOT NULL AND u.fall_name_2_fr IS DISTINCT FROM w.fall_name_2_fr
        THEN u.fall_name_2_fr ELSE w.fall_name_2_fr END,
      waterbody_name_en = CASE WHEN u.waterbody_name_en IS NOT NULL AND u.waterbody_name_en IS DISTINCT FROM w.waterbody_name_en
        THEN u.waterbody_name_en ELSE w.waterbody_name_en END,
      waterbody_name_fr = CASE WHEN u.waterbody_name_fr IS NOT NULL AND u.waterbody_name_fr IS DISTINCT FROM w.waterbody_name_fr
        THEN u.waterbody_name_fr ELSE w.waterbody_name_fr END,
      fall_height_m = CASE WHEN u.fall_height_m IS NOT NULL AND u.fall_height_m IS DISTINCT FROM w.fall_height_m
        THEN u.fall_height_m ELSE w.fall_height_m END,
      comments = CASE WHEN u.comments IS NOT NULL AND u.comments IS DISTINCT FROM w.comments
        THEN u.comments ELSE w.comments END,
      passability_status_code = CASE WHEN u.passability_status_code IS NOT NULL AND u.passability_status_code IS DISTINCT FROM w.passability_status_code
        THEN u.passability_status_code ELSE w.passability_status_code END,
      waterfall_type_code = CASE WHEN u.waterfall_type_code IS NOT NULL AND u.waterfall_type_code IS DISTINCT FROM w.waterfall_type_code
        THEN u.waterfall_type_code ELSE w.waterfall_type_code END,
      passability_status_note = CASE WHEN u.passability_status_note IS NOT NULL AND u.passability_status_note IS DISTINCT FROM w.passability_status_note
        THEN u.passability_status_note ELSE w.passability_status_note END,
      use_analysis = CASE WHEN u.use_analysis IS NOT NULL AND u.use_analysis IS DISTINCT FROM w.use_analysis
        THEN u.use_analysis ELSE w.use_analysis END
    FROM %s u
    WHERE w.cabd_id = u.cabd_id
      AND u.id IN (SELECT id FROM _wf_publishable)
      AND u.entry_classification IN ('new feature','modify feature')
  $q$, staging_table);

  ---------------------------------------------------------------------------
  -- Delete ONLY successfully published rows from staging (publishable only)
  -- Leave rows missing data_source in staging for later reprocessing.
  ---------------------------------------------------------------------------
  EXECUTE format($q$
    DELETE FROM %s u
    USING _wf_publishable p
    WHERE u.id = p.id
  $q$, staging_table);

  GET DIAGNOSTICS deleted_from_staging = ROW_COUNT;
  EXECUTE format('UPDATE %s SET processing_status = ''ready'' WHERE processing_status = ''wait''', staging_table);
  -- Finalize all live waterfalls in this same transaction.
  PERFORM cabd.finalize_waterfall_attributes();
  RETURN deleted_from_staging;
END;
$$;