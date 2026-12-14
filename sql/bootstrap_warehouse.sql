-- One-time bootstrap for the ETL warehouse. Run as the Postgres superuser; the
-- password is substituted by psql (-v), never committed.
--
--   kubectl exec -i -n platform-services postgresql-0 -- \
--     psql -U postgres -v etl_password="'<WAREHOUSE_DB_PASSWORD>'" -f - < sql/bootstrap_warehouse.sql
--
-- Re-running is safe. The `etl` role owns the database, so pipelines create their
-- own schemas through versioned migrations (pipelines/<name>/sql/*.sql).

SELECT format('CREATE ROLE etl LOGIN PASSWORD %L', :etl_password)
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'etl')
\gexec

SELECT format('ALTER ROLE etl PASSWORD %L', :etl_password)
\gexec

SELECT 'CREATE DATABASE warehouse OWNER etl'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'warehouse')
\gexec
