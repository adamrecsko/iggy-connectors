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

-- Creates a second pluggable database for the tests of several PDBs, with a USERS tablespace. Without that tablespace
-- the PDB opens restricted (ORA-959), because the common XStream administrator cannot synchronize. Run as SYSDBA in
-- the CDB root. The password must not contain a quote or an ampersand, because it is substituted into the SQL text:
--   sqlplus / as sysdba @create_second_pdb.sql ORCLPDB2 <pdb_admin_password>
-- The datafiles go to the directory of the seed PDB, with the seed name replaced by the name of the new PDB.

WHENEVER SQLERROR EXIT FAILURE
SET SERVEROUTPUT ON VERIFY OFF
DEFINE pdb_name = '&1'
DEFINE pdb_password = '&2'

COLUMN seed_directory NEW_VALUE seed_directory NOPRINT
SELECT SUBSTR(name, 1, INSTR(name, '/', -1)) AS seed_directory FROM v$datafile WHERE con_id = 2 AND ROWNUM = 1;
COLUMN pdb_directory NEW_VALUE pdb_directory NOPRINT
SELECT REPLACE('&seed_directory', '/pdbseed/', '/' || UPPER('&pdb_name') || '/') AS pdb_directory FROM dual;

CREATE PLUGGABLE DATABASE &pdb_name ADMIN USER pdbadmin IDENTIFIED BY "&pdb_password" FILE_NAME_CONVERT = ('&seed_directory', '&pdb_directory');
ALTER PLUGGABLE DATABASE &pdb_name OPEN;
ALTER SESSION SET CONTAINER = &pdb_name;
CREATE TABLESPACE users DATAFILE '&pdb_directory.users01.dbf' SIZE 100M AUTOEXTEND ON;
ALTER SESSION SET CONTAINER = CDB$ROOT;
ALTER PLUGGABLE DATABASE &pdb_name CLOSE IMMEDIATE;
ALTER PLUGGABLE DATABASE &pdb_name OPEN;
ALTER PLUGGABLE DATABASE &pdb_name SAVE STATE;
SELECT name, open_mode, restricted FROM v$pdbs WHERE name = UPPER('&pdb_name');
EXIT
