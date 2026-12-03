-- Run AFTER the fact load. Links gold.fact_trips to its dimensions (star schema).
-- NOCHECK: the existing rows are not re-checked here (the dbt relationships tests do that).
Use nyc_taxi_dw;
Go

If Not Exists (Select 1 From sys.foreign_keys Where name = 'fk_fact_pickup_date')
    Alter Table gold.fact_trips With Nocheck Add Constraint fk_fact_pickup_date
        Foreign Key (pickup_date_key) References gold.dim_date (date_key);
If Not Exists (Select 1 From sys.foreign_keys Where name = 'fk_fact_dropoff_date')
    Alter Table gold.fact_trips With Nocheck Add Constraint fk_fact_dropoff_date
        Foreign Key (dropoff_date_key) References gold.dim_date (date_key);
If Not Exists (Select 1 From sys.foreign_keys Where name = 'fk_fact_taxi_type')
    Alter Table gold.fact_trips With Nocheck Add Constraint fk_fact_taxi_type
        Foreign Key (taxi_type_key) References gold.dim_taxi_type (taxi_type_key);
If Not Exists (Select 1 From sys.foreign_keys Where name = 'fk_fact_pu_location')
    Alter Table gold.fact_trips With Nocheck Add Constraint fk_fact_pu_location
        Foreign Key (pu_location_key) References gold.dim_location (location_key);
If Not Exists (Select 1 From sys.foreign_keys Where name = 'fk_fact_do_location')
    Alter Table gold.fact_trips With Nocheck Add Constraint fk_fact_do_location
        Foreign Key (do_location_key) References gold.dim_location (location_key);
If Not Exists (Select 1 From sys.foreign_keys Where name = 'fk_fact_payment')
    Alter Table gold.fact_trips With Nocheck Add Constraint fk_fact_payment
        Foreign Key (payment_key) References gold.dim_payment (payment_key);
Go

-- Pack the columnstore (removes the tombstone row groups left by the bulk load)
Alter Index cci_fact_trips On gold.fact_trips Reorganize With (Compress_All_Row_Groups = On);
Go

Select name, is_not_trusted From sys.foreign_keys Where parent_object_id = Object_id('gold.fact_trips');
Go