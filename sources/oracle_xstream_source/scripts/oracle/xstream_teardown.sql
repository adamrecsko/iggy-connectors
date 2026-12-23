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

-- Removes one object that the Oracle source tests or the setup left behind. Run as SYSDBA in the CDB root, once for each
-- object. A suite that finds leftovers prints the exact commands, servers first:
--   sqlplus / as sysdba @xstream_teardown.sql server IGGYT_3
--   sqlplus / as sysdba @xstream_teardown.sql schema IGGYT_3 ORCLPDB1
-- The script drops only the object that you name, and only when its name has the form IGGYT_<number>. It never matches
-- by pattern, so an object of another run, another PDB or another connector stays. A name that does not exist is
-- reported and skipped. Do not run it while a suite runs.
--   server <name>:        drops the outbound server, with its capture and apply processes.
--   schema <name> <pdb>:  drops the user of that name in that PDB with CASCADE, and with it the tables of the test.
-- The script never drops the XStream administrator, which a suite needs to log in and other connectors may use.
-- It needs a CDB. On a non-CDB, drop the objects by hand.

WHENEVER SQLERROR EXIT FAILURE
SET SERVEROUTPUT ON VERIFY OFF
DEFINE kind = '&1'
DEFINE target = '&2'
-- Defines the optional third argument as empty when it is missing. Otherwise SQL*Plus stops and asks for it.
SET TERMOUT OFF
COLUMN optional_pdb NEW_VALUE 3 NOPRINT
SELECT NULL AS optional_pdb FROM dual WHERE 1 = 0;
SET TERMOUT ON

DECLARE
  kind CONSTANT VARCHAR2(10) := LOWER('&kind');
  target CONSTANT VARCHAR2(128) := UPPER('&target');
  pdb CONSTANT VARCHAR2(128) := UPPER('&3');
  test_name CONSTANT VARCHAR2(30) := '^IGGYT_[0-9]+$';
  valid NUMBER;
  found NUMBER;
BEGIN
  IF kind IN ('server', 'schema') THEN
    SELECT COUNT(*) INTO valid FROM dual WHERE REGEXP_LIKE(target, test_name);
    IF valid = 0 THEN
      RAISE_APPLICATION_ERROR(-20001, target || ' is not a test object, its name must have the form IGGYT_<number>');
    END IF;
  END IF;

  IF kind = 'server' THEN
    SELECT COUNT(*) INTO found FROM dba_xstream_outbound WHERE server_name = target;
    IF found = 0 THEN
      DBMS_OUTPUT.PUT_LINE('No outbound server ' || target || ' exists.');
    ELSE
      DBMS_XSTREAM_ADM.DROP_OUTBOUND(target);
      DBMS_OUTPUT.PUT_LINE('Dropped the outbound server ' || target || '.');
    END IF;

  ELSIF kind = 'schema' THEN
    IF pdb IS NULL THEN
      RAISE_APPLICATION_ERROR(-20002, 'name the PDB of the schema as the third argument');
    END IF;
    SELECT COUNT(*) INTO found FROM cdb_users u JOIN cdb_pdbs p ON p.con_id = u.con_id WHERE p.pdb_name = pdb AND u.username = target;
    IF found = 0 THEN
      DBMS_OUTPUT.PUT_LINE('No user ' || target || ' exists in ' || pdb || '.');
    ELSE
      EXECUTE IMMEDIATE 'ALTER SESSION SET CONTAINER = ' || DBMS_ASSERT.SIMPLE_SQL_NAME(pdb);
      EXECUTE IMMEDIATE 'DROP USER ' || DBMS_ASSERT.SIMPLE_SQL_NAME(target) || ' CASCADE';
      DBMS_OUTPUT.PUT_LINE('Dropped the user ' || target || ' in ' || pdb || '.');
    END IF;

  ELSE
    RAISE_APPLICATION_ERROR(-20003, 'the first argument must be server or schema, got ' || kind);
  END IF;
END;
/
ALTER SESSION SET CONTAINER = CDB$ROOT;
EXIT
