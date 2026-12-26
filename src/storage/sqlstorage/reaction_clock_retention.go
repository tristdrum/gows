package sqlstorage

import "context"

// Prune and Seed must agree with Info.Timestamp.Unix(), even when the
// PostgreSQL wall-clock index omits an offset or rounds a fraction. Invalid
// legacy clocks give no evidence about other messages in the same database.
func (c *GContainer) installMaintenanceClock(ctx context.Context) error {
	if c.dialect != "postgres" {
		return nil
	}
	_, err := c.db.ExecContext(ctx, `CREATE OR REPLACE FUNCTION gows_provider_second_v1(payload text)
		RETURNS bigint LANGUAGE plpgsql IMMUTABLE STRICT AS $$
		DECLARE t text;
		BEGIN
			t := payload::json #>> '{Info,Timestamp}';
			IF t !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}([.][0-9]+)?(Z|[+-][0-9]{2}:[0-9]{2})$' THEN
				RETURN NULL;
			END IF;
			RETURN extract(epoch FROM regexp_replace(t,'[.][0-9]+','')::timestamptz)::bigint;
		EXCEPTION WHEN data_exception THEN RETURN NULL;
		END; $$`)
	return err
}

// m is always the gows_messages alias. Remove subsecond precision before
// conversion because both engines can round into the following second.
func providerSecondSQL(dialect string) string {
	if dialect == "postgres" {
		return "gows_provider_second_v1(m.data)"
	}
	const stamp = "json_extract(m.data,'$.Info.Timestamp')"
	return `CASE WHEN json_valid(m.data) THEN CAST(strftime('%s',substr(` + stamp + `,1,19) ||
		CASE WHEN substr(` + stamp + `,-1)='Z' THEN 'Z' ELSE substr(` + stamp + `,-6) END) AS INTEGER) END`
}
