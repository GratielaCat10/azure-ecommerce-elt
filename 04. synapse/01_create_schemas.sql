
-- Creates the staging and dwh schemas if they do not already exist.

IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'staging') EXEC('CREATE SCHEMA staging');
IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'dwh')     EXEC('CREATE SCHEMA dwh');