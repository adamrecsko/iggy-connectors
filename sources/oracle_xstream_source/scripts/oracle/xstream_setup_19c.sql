-- Licensed to the Apache Software Foundation (ASF) under one
-- or more contributor license agreements.  See the NOTICE file
-- distributed with this work for additional information
-- regarding copyright ownership.  The ASF licenses this file
-- to you under the Apache License, Version 2.0 (the
-- "License"); you may not use this file except in compliance
-- with the License.  You may obtain a copy of the License at
--
--   http://www.apache.org/licenses/LICENSE-2.0
--
-- Unless required by applicable law or agreed to in writing,
-- software distributed under the License is distributed on an
-- "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
-- KIND, either express or implied.  See the License for the
-- specific language governing permissions and limitations
-- under the License.

-- One-time setup of a 19c database for the Oracle XStream source. Run as SYSDBA in the CDB root (or in a non-CDB):
--   sqlplus / as sysdba @xstream_setup_19c.sql c##xstrmadmin <password>
-- Use a name that starts with c## on a CDB, and a plain name on a non-CDB. The script does not restart the database,
-- so the database must already be in ARCHIVELOG mode.
-- It runs again without harm. An account that already exists keeps its password, because other connectors may use it.
-- To reset the password, run ALTER USER yourself.
-- The password is used only when the account is created. It must not contain a quote or an ampersand, because it is
-- substituted into the SQL text.

WHENEVER SQLERROR EXIT FAILURE
SET SERVEROUTPUT ON VERIFY OFF
DEFINE admin_name = '&1'
DEFINE admin_password = '&2'

DECLARE
  archive_mode VARCHAR2(30);
  is_cdb       VARCHAR2(3);
  admin        VARCHAR2(128) := UPPER('&admin_name');
  existing     NUMBER;
  everywhere   VARCHAR2(20);
  pool_size    NUMBER;
  -- 300M, the smallest streams pool that this setup needs. A larger value that a DBA set stays.
  pool_minimum CONSTANT NUMBER := 314572800;
BEGIN
  SELECT log_mode, cdb INTO archive_mode, is_cdb FROM v$database;
  IF archive_mode <> 'ARCHIVELOG' THEN
    RAISE_APPLICATION_ERROR(-20001, 'The database must be in ARCHIVELOG mode.');
  END IF;
  everywhere := CASE is_cdb WHEN 'YES' THEN ' CONTAINER=ALL' ELSE '' END;

  EXECUTE IMMEDIATE 'ALTER DATABASE ADD SUPPLEMENTAL LOG DATA';
  EXECUTE IMMEDIATE 'ALTER SYSTEM SET enable_goldengate_replication = TRUE SCOPE = BOTH';
  SELECT TO_NUMBER(value) INTO pool_size FROM v$parameter WHERE name = 'streams_pool_size';
  IF pool_size < pool_minimum THEN
    EXECUTE IMMEDIATE 'ALTER SYSTEM SET streams_pool_size = 300M SCOPE = BOTH';
  END IF;

  SELECT COUNT(*) INTO existing FROM dba_users WHERE username = admin;
  IF existing = 0 THEN
    EXECUTE IMMEDIATE 'CREATE USER ' || admin || ' IDENTIFIED BY "&admin_password" DEFAULT TABLESPACE users QUOTA UNLIMITED ON users' || everywhere;
  END IF;
  EXECUTE IMMEDIATE 'GRANT CREATE SESSION, CONNECT, RESOURCE TO ' || admin || everywhere;
  IF is_cdb = 'YES' THEN
    EXECUTE IMMEDIATE 'ALTER USER ' || admin || ' SET CONTAINER_DATA = ALL CONTAINER = CURRENT';
  END IF;
  DBMS_XSTREAM_AUTH.GRANT_ADMIN_PRIVILEGE(
    grantee                 => admin,
    privilege_type          => 'CAPTURE',
    grant_select_privileges => TRUE,
    container               => CASE is_cdb WHEN 'YES' THEN 'ALL' ELSE 'CURRENT' END);
  DBMS_OUTPUT.PUT_LINE('XStream administrator ' || admin || ' is ready.');
END;
/
EXIT
