CREATE OR REFRESH STREAMING TABLE uber.silver.silver_obt
AS

SELECT
    s.*,
    vm.vehicle_make,
    vt.vehicle_type,
    vt.description,
    vt.base_rate,
    vt.per_mile,
    vt.per_minute,
    rs.ride_status,
    rs.is_completed,
    pm.payment_method,
    pm.is_card,
    pm.requires_auth,
    c.city AS pickup_city,
    c.state,
    c.region,
    c.updated_at AS city_updated_at,
    cr.cancellation_reason

FROM STREAM(uber.bronze.stg_rides)
WATERMARK booking_timestamp DELAY OF INTERVAL 3 MINUTES s

LEFT JOIN uber.bronze.map_vehicle_makes vm
    ON s.vehicle_make_id = vm.vehicle_make_id

LEFT JOIN uber.bronze.map_vehicle_types vt
    ON s.vehicle_type_id = vt.vehicle_type_id

LEFT JOIN uber.bronze.map_ride_statuses rs
    ON s.ride_status_id = rs.ride_status_id

LEFT JOIN uber.bronze.map_payment_methods pm
    ON s.payment_method_id = pm.payment_method_id

LEFT JOIN uber.bronze.map_cities c
    ON s.pickup_city_id = c.city_id

LEFT JOIN uber.bronze.map_cancellation_reasons cr
    ON s.cancellation_reason_id = cr.cancellation_reason_id;