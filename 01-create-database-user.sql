-- Run as ADMIN in SQLcl or SQL*Plus against the intended demo database.
-- CREATE USER fails if SHOP already exists. It never replaces the schema.

WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
SET DEFINE ON
SET ECHO OFF
SET VERIFY OFF

ACCEPT demo_password CHAR PROMPT 'Enter a new password for SHOP: ' HIDE
CREATE USER SHOP IDENTIFIED BY "&&demo_password";
UNDEFINE demo_password

GRANT CONNECT, RESOURCE, SODA_APP, DB_DEVELOPER_ROLE TO SHOP;
GRANT CREATE NOTIFICATION DIRECTIVE TO SHOP;
ALTER USER SHOP QUOTA UNLIMITED ON DATA;

BEGIN
  ords_admin.enable_schema(
    p_enabled             => TRUE,
    p_schema              => 'SHOP',
    p_url_mapping_pattern => 'orders'
  );
  COMMIT;
END;
/
