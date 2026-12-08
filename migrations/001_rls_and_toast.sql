-- Sanitized Reference Migration: Fail-Closed Multi-Tenant RLS & TOAST Safe Batch Ledger
-- Executed as schema owner (postgres). Application connects strictly as emmai_app (NOBYPASSRLS).

DO $$
BEGIN
  IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'emmai_app') THEN
    CREATE ROLE emmai_app WITH LOGIN PASSWORD 'lab_app_pass' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
  ELSE
    ALTER ROLE emmai_app WITH LOGIN PASSWORD 'lab_app_pass' NOSUPERUSER NOCREATEDB NOCREATEROLE NOBYPASSRLS;
  END IF;
END
$$;

CREATE TABLE IF NOT EXISTS clinics (
  id uuid PRIMARY KEY,
  slug text NOT NULL UNIQUE,
  created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS import_batches (
  id uuid PRIMARY KEY,
  clinic_id uuid NOT NULL REFERENCES clinics(id) ON DELETE RESTRICT,
  source_system text NOT NULL,
  started_at timestamptz NOT NULL DEFAULT now(),
  completed_at timestamptz,
  reverted_at timestamptz,
  rows_inserted integer NOT NULL DEFAULT 0,
  CONSTRAINT import_batches_clinic_id_id_key UNIQUE (clinic_id, id)
);

CREATE TABLE IF NOT EXISTS clinical_notes (
  id bigserial PRIMARY KEY,
  clinic_id uuid NOT NULL REFERENCES clinics(id) ON DELETE RESTRICT,
  patient_id uuid NOT NULL,
  source_record_id text,
  patient_identity_key text NOT NULL,
  payload_sha256 char(64) NOT NULL,
  soap_payload jsonb NOT NULL,
  signed_at timestamptz,
  content_sha256 char(64),
  import_batch_id uuid,
  created_at timestamptz NOT NULL DEFAULT now(),
  CONSTRAINT clinical_notes_clinic_batch_fk
    FOREIGN KEY (clinic_id, import_batch_id) REFERENCES import_batches (clinic_id, id) ON DELETE RESTRICT
);

-- 2-layer unique deduplication constraints scoped per clinic (enforced atomically via ON CONFLICT DO NOTHING)
CREATE UNIQUE INDEX IF NOT EXISTS idx_clinical_notes_clinic_source_rec
  ON clinical_notes (clinic_id, source_record_id)
  WHERE source_record_id IS NOT NULL;

CREATE UNIQUE INDEX IF NOT EXISTS idx_clinical_notes_clinic_patient_hash
  ON clinical_notes (clinic_id, patient_identity_key, payload_sha256);

CREATE INDEX IF NOT EXISTS idx_clinical_notes_clinic_batch
  ON clinical_notes (clinic_id, import_batch_id)
  WHERE import_batch_id IS NOT NULL;

-- Defense-in-depth immutability & non-null digest guard for signed clinical notes
CREATE OR REPLACE FUNCTION enforce_signed_note_immutability()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
  IF TG_OP IN ('INSERT', 'UPDATE') AND NEW.signed_at IS NOT NULL AND NEW.content_sha256 IS NULL THEN
    RAISE EXCEPTION 'Signed clinical_notes row must include content_sha256'
      USING ERRCODE = 'check_violation';
  END IF;
  IF TG_OP IN ('UPDATE', 'DELETE') AND OLD.signed_at IS NOT NULL THEN
    RAISE EXCEPTION 'Signed clinical_notes row id=% is immutable (append addenda instead)', OLD.id
      USING ERRCODE = 'check_violation';
  END IF;
  IF TG_OP = 'DELETE' THEN
    RETURN OLD;
  END IF;
  RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS prevent_signed_note_mutation ON clinical_notes;
CREATE TRIGGER prevent_signed_note_mutation
  BEFORE INSERT OR UPDATE OR DELETE ON clinical_notes
  FOR EACH ROW
  EXECUTE FUNCTION enforce_signed_note_immutability();

-- Mandatory BOTH ENABLE and FORCE ROW LEVEL SECURITY
ALTER TABLE import_batches ENABLE ROW LEVEL SECURITY;
ALTER TABLE import_batches FORCE ROW LEVEL SECURITY;

ALTER TABLE clinical_notes ENABLE ROW LEVEL SECURITY;
ALTER TABLE clinical_notes FORCE ROW LEVEL SECURITY;

DROP POLICY IF EXISTS import_batches_clinic_isolation ON import_batches;
CREATE POLICY import_batches_clinic_isolation ON import_batches
  AS RESTRICTIVE
  FOR ALL
  TO emmai_app
  USING (clinic_id = NULLIF(current_setting('app.current_clinic_id', true), '')::uuid)
  WITH CHECK (clinic_id = NULLIF(current_setting('app.current_clinic_id', true), '')::uuid);

DROP POLICY IF EXISTS import_batches_clinic_permissive ON import_batches;
CREATE POLICY import_batches_clinic_permissive ON import_batches
  FOR ALL
  TO emmai_app
  USING (clinic_id = NULLIF(current_setting('app.current_clinic_id', true), '')::uuid)
  WITH CHECK (clinic_id = NULLIF(current_setting('app.current_clinic_id', true), '')::uuid);

DROP POLICY IF EXISTS clinical_notes_clinic_isolation ON clinical_notes;
DROP POLICY IF EXISTS clinical_notes_clinic_restrictive ON clinical_notes;
-- Defense in depth: RESTRICTIVE guarantees future permissive policies cannot leak across clinics
CREATE POLICY clinical_notes_clinic_restrictive ON clinical_notes
  AS RESTRICTIVE
  FOR ALL
  TO emmai_app
  USING (clinic_id = NULLIF(current_setting('app.current_clinic_id', true), '')::uuid)
  WITH CHECK (clinic_id = NULLIF(current_setting('app.current_clinic_id', true), '')::uuid);

DROP POLICY IF EXISTS clinical_notes_clinic_permissive ON clinical_notes;
CREATE POLICY clinical_notes_clinic_permissive ON clinical_notes
  FOR ALL
  TO emmai_app
  USING (clinic_id = NULLIF(current_setting('app.current_clinic_id', true), '')::uuid)
  WITH CHECK (clinic_id = NULLIF(current_setting('app.current_clinic_id', true), '')::uuid);

-- Composite vs. Selective Partial Index benchmark table
CREATE TABLE IF NOT EXISTS tenant_events (
  id bigserial PRIMARY KEY,
  tenant_id uuid NOT NULL,
  status text NOT NULL CHECK (status IN ('PENDING', 'PROCESSED', 'FAILED')),
  created_at timestamptz NOT NULL DEFAULT now(),
  payload jsonb NOT NULL DEFAULT '{}'::jsonb
);

CREATE INDEX IF NOT EXISTS idx_events_tenant_status_created
  ON tenant_events (tenant_id, status, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_events_pending_tenant_created
  ON tenant_events (tenant_id, created_at DESC)
  WHERE status = 'PENDING';

-- Grant least-privilege runtime access to emmai_app (never owner, never BYPASSRLS)
GRANT USAGE ON SCHEMA public TO emmai_app;
GRANT SELECT ON clinics TO emmai_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON import_batches, clinical_notes TO emmai_app;
GRANT USAGE, SELECT ON SEQUENCE clinical_notes_id_seq TO emmai_app;
GRANT SELECT, INSERT, UPDATE ON tenant_events TO emmai_app;
GRANT USAGE, SELECT ON SEQUENCE tenant_events_id_seq TO emmai_app;
