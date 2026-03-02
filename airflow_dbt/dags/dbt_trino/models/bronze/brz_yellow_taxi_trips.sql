with source as (
    select
        *
    from {{ source('raw', 'raw_yellow_trips') }}
),
renamed as (
    select
        -- identifiers
        cast(VendorID as integer) as vendor_id,
        cast(ratecodeid as integer) as rate_code_id,
        cast(pulocationid as integer) as pu_location_id,
        cast(dolocationid as integer) as do_location_id,

        -- timestamps
        cast(tpep_pickup_datetime as timestamp) as pickup_datetime,
        cast(tpep_dropoff_datetime as timestamp) as dropoff_datetime,

        -- trip info
        cast(store_and_fwd_flag as varchar) as store_and_fwd_flag,
        cast(passenger_count as integer) as passenger_count,
        cast(trip_distance as double) as trip_distance,

        -- payment info
        cast(fare_amount as double) as fare_amount,
        cast(extra as double) as extra,
        cast(mta_tax as double) as mta_tax,
        cast(tip_amount as double) as tip_amount,
        cast(tolls_amount as double) as tolls_amount,
        cast(improvement_surcharge as double) as improvement_surcharge,
        cast(total_amount as double) as total_amount,
        cast(payment_type as integer) as payment_type,
        'yellow' as taxi_type
    from source
    where VendorID is not null and total_amount >= 0
)

select distinct* from renamed

{% if target.name == 'dev' %}
    limit 500
{% endif %}

-- To save resources for this lab, we limit the number of records inserted into the production table. In a real-world scenario, we would not include this limit and would instead rely on partitioning and other optimizations to handle the large volume of data.
{% if target.name == 'prod' %}
    limit 5000
{% endif %}