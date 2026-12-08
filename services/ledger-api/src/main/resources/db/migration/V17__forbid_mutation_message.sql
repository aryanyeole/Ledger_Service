-- forbid_mutation() names the table and the operation it refused (D-158). V3's message,
-- "<table> is append-only", was wrong for payments and idempotency_keys, which aren't
-- append-only tables. Only the message changes: same restrict_violation (23001), same triggers.
-- CREATE OR REPLACE keeps the owner and grants but not the settings, so SET search_path is
-- restated (D-040).

CREATE OR REPLACE FUNCTION public.forbid_mutation() RETURNS trigger
  LANGUAGE plpgsql
  SET search_path = pg_catalog, public, pg_temp
AS $$
BEGIN
  RAISE EXCEPTION '% does not allow %', TG_TABLE_NAME, TG_OP
    USING ERRCODE = 'restrict_violation';
  RETURN NULL;
END $$;
