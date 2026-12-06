\getenv db_name PGDATABASE
\getenv migrator_password MIGRATOR_DB_PASSWORD

\getenv auth_role AUTH_DB_USER
\getenv auth_password AUTH_DB_PASSWORD
\getenv catalog_role CATALOG_DB_USER
\getenv catalog_password CATALOG_DB_PASSWORD
\getenv booking_role BOOKING_DB_USER
\getenv booking_password BOOKING_DB_PASSWORD
\getenv notification_role NOTIFICATION_DB_USER
\getenv notification_password NOTIFICATION_DB_PASSWORD

SELECT format('CREATE ROLE %I LOGIN PASSWORD %L', r.role_name, r.role_password)
FROM (
    VALUES
        ('eventix_migrator', :'migrator_password'),
        (:'auth_role', :'auth_password'),
        (:'catalog_role', :'catalog_password'),
        (:'booking_role', :'booking_password'),
        (:'notification_role', :'notification_password')
) AS r(role_name, role_password)
WHERE NOT EXISTS (
    SELECT 1 FROM pg_roles WHERE rolname = r.role_name
)
\gexec

ALTER DATABASE :"db_name" OWNER TO eventix_migrator;
ALTER SCHEMA public OWNER TO eventix_migrator;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;