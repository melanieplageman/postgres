/* contrib/pg_surgery/pg_surgery--1.0--1.1.sql */

\echo Use "ALTER EXTENSION pg_surgery UPDATE TO '1.1'" to load this file. \quit

CREATE FUNCTION pg_log_full_page_image(regclass, text, bigint)
RETURNS pg_lsn
AS 'MODULE_PATHNAME', 'pg_log_full_page_image'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;

REVOKE EXECUTE ON FUNCTION pg_log_full_page_image(regclass, text, bigint) FROM PUBLIC;
