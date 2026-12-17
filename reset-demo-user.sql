-- Run separately as ADMIN in SQLcl or SQL*Plus on a disposable demo database.
-- This removes SHOP and all its objects. Run 01-create-database-user.sql afterward.

WHENEVER SQLERROR EXIT SQL.SQLCODE ROLLBACK
SET DEFINE ON
SET VERIFY OFF

PROMPT WARNING: This permanently drops SHOP and all its objects.
ACCEPT confirm_reset NUMBER PROMPT 'Enter 1 to drop SHOP, or 0 to cancel: '

BEGIN
  IF &confirm_reset <> 1 THEN
    raise_application_error(-20000, 'SHOP reset cancelled.');
  END IF;
  EXECUTE IMMEDIATE 'DROP USER SHOP CASCADE';
END;
/
UNDEFINE confirm_reset
