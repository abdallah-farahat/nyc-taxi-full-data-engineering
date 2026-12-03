-- Serving aggregates. Money is stored as exact Decimal values, never as Float.
-- Safe to re-run: the tables are rebuilt from the lakehouse by sync_gold_to_sqlserver.py.
Use nyc_taxi_dw;
Go

Drop Table If Exists gold.agg_trips_hourly;
Drop Table If Exists gold.agg_trips_daily;
Go

Create Table gold.agg_trips_daily (
    pickup_date_key           Int            Not Null,
    taxi_type_key             Int            Not Null,
    pu_location_key           Int            Not Null,
    payment_key               Int            Not Null,
    trip_count                Bigint         Not Null,
    positive_trip_count       Bigint         Not Null,
    flagged_trip_count        Bigint         Not Null,
    distance_sum              Decimal(18, 2) Null,
    duration_min_sum          Decimal(18, 2) Null,
    fare_sum                  Decimal(18, 2) Null,
    total_sum                 Decimal(18, 2) Null,
    tolls_sum                 Decimal(18, 2) Null,
    congestion_surcharge_sum  Decimal(18, 2) Null,
    cbd_fee_sum               Decimal(18, 2) Null,
    card_trip_count           Bigint         Not Null,
    card_tip_sum              Decimal(18, 2) Null,
    Constraint pk_agg_trips_daily
        Primary Key (pickup_date_key, taxi_type_key, pu_location_key, payment_key),
    Constraint fk_daily_date     Foreign Key (pickup_date_key) References gold.dim_date (date_key),
    Constraint fk_daily_taxi     Foreign Key (taxi_type_key)   References gold.dim_taxi_type (taxi_type_key),
    Constraint fk_daily_location Foreign Key (pu_location_key) References gold.dim_location (location_key),
    Constraint fk_daily_payment  Foreign Key (payment_key)     References gold.dim_payment (payment_key)
);

Create Table gold.agg_trips_hourly (
    pickup_date_key      Int            Not Null,
    pickup_hour          Int            Not Null,
    taxi_type_key        Int            Not Null,
    trip_count           Bigint         Not Null,
    positive_trip_count  Bigint         Not Null,
    total_sum            Decimal(18, 2) Null,
    distance_sum         Decimal(18, 2) Null,
    duration_min_sum     Decimal(18, 2) Null,
    Constraint pk_agg_trips_hourly Primary Key (pickup_date_key, pickup_hour, taxi_type_key),
    Constraint fk_hourly_date Foreign Key (pickup_date_key) References gold.dim_date (date_key),
    Constraint fk_hourly_taxi Foreign Key (taxi_type_key)   References gold.dim_taxi_type (taxi_type_key)
);
Go