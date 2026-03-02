select
    coalesce(pu_zone, 'Unknown') as pu_zone,
    cast(pickup_datetime as date) as trip_date,
    taxi_type,
    sum(total_amount) as total_revenue_daily,
    count(trip_id) as total_trips_daily,
    avg(passenger_count) as avg_passenger_count_daily,
    avg(trip_distance) as avg_trip_distance_daily
from {{ ref('fct_trips') }}
group by pu_zone, cast(pickup_datetime as date), taxi_type