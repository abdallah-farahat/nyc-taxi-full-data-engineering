-- One-time setup of the warehouse database. Run with Windows Authentication.
If Db_id('nyc_taxi_dw') Is Null Create Database nyc_taxi_dw;
Go

-- Bulk loads of tens of millions of rows would make the log huge under the full recovery model
Alter Database nyc_taxi_dw Set Recovery Simple;
Go

-- Leave RAM for Docker: it uses 20 of the 32 GB
Exec sp_configure 'show advanced options', 1;
Reconfigure;
Exec sp_configure 'max server memory (MB)', 6144;
Reconfigure;
Go

-- The login is created by hand because its password comes from the .env file and must never be in Git:
--   Create Login datapill_user With Password = '<value of SQLSERVER_PASSWORD>';
--   Use nyc_taxi_dw;
--   Create User datapill_user For Login datapill_user;
--   Alter Role db_owner Add Member datapill_user;