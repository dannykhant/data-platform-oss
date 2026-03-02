with trips as (
    select * from {{ ref('brz_yellow_taxi_trips') }}
)
, latest as (
    select 
    *,
    row_number() over (
        partition by
            vendor_id,
            pickup_datetime,
            pu_location_id,
            do_location_id,
            taxi_type
        order by
            dropoff_datetime desc
    ) as rn  
    from trips
)
, deduped as (
    select 
        *
    from latest
    where rn = 1
)
, cleaned_enriched as (
    select 
    {{ dbt_utils.generate_surrogate_key([
        't.vendor_id', 
        't.pickup_datetime', 
        't.pu_location_id',
        't.do_location_id',
        't.taxi_type'
    ]) }} as trip_id,

    t.vendor_id,
    t.rate_code_id,
    t.pu_location_id,
    t.do_location_id,
    t.pickup_datetime,
    t.dropoff_datetime,
    t.store_and_fwd_flag,
    t.passenger_count,
    t.trip_distance,
    t.fare_amount,        
    t.extra,
    t.mta_tax,
    t.tip_amount, 
    t.tolls_amount,
    t.improvement_surcharge,
    t.total_amount,
    t.payment_type,
    t.taxi_type
    from deduped t
)

select * from cleaned_enriched