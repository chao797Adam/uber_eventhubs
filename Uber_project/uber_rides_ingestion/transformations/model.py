from pyspark import pipelines as dp


# ==================================================
# Dim Passenger - SCD Type 1
# ==================================================

@dp.temporary_view
@dp.expect_or_drop("valid_passenger_id", "passenger_id IS NOT NULL")
@dp.expect_or_drop("valid_sequence", "booking_timestamp IS NOT NULL")
def dim_passenger_view():
    df = spark.readStream.table("uber.silver.silver_obt")

    return df.select(
        "passenger_id",
        "passenger_name",
        "passenger_email",
        "passenger_phone",
        "booking_timestamp"
    )


dp.create_streaming_table("uber.gold.dim_passenger")

dp.create_auto_cdc_flow(
    target="uber.gold.dim_passenger",
    source="dim_passenger_view",
    keys=["passenger_id"],
    sequence_by="booking_timestamp",
    except_column_list=["booking_timestamp"],
    stored_as_scd_type=1
)


# ==================================================
# Dim Driver - SCD Type 1
# ==================================================

@dp.temporary_view
@dp.expect_or_drop("valid_driver_id", "driver_id IS NOT NULL")
@dp.expect_or_drop("valid_sequence", "booking_timestamp IS NOT NULL")
def dim_driver_view():
    df = spark.readStream.table("uber.silver.silver_obt")

    return df.select(
        "driver_id",
        "driver_name",
        "driver_rating",
        "driver_phone",
        "driver_license",
        "booking_timestamp"
    )


dp.create_streaming_table("uber.gold.dim_driver")

dp.create_auto_cdc_flow(
    target="uber.gold.dim_driver",
    source="dim_driver_view",
    keys=["driver_id"],
    sequence_by="booking_timestamp",
    except_column_list=["booking_timestamp"],
    stored_as_scd_type=1
)


# ==================================================
# Dim Vehicle - SCD Type 1
# ==================================================

@dp.temporary_view
@dp.expect_or_drop("valid_vehicle_id", "vehicle_id IS NOT NULL")
@dp.expect_or_drop("valid_sequence", "booking_timestamp IS NOT NULL")
def dim_vehicle_view():
    df = spark.readStream.table("uber.silver.silver_obt")

    return df.select(
        "vehicle_id",
        "vehicle_make_id",
        "vehicle_type_id",
        "vehicle_model",
        "vehicle_color",
        "license_plate",
        "vehicle_make",
        "vehicle_type",
        "booking_timestamp"
    )


dp.create_streaming_table("uber.gold.dim_vehicle")

dp.create_auto_cdc_flow(
    target="uber.gold.dim_vehicle",
    source="dim_vehicle_view",
    keys=["vehicle_id"],
    sequence_by="booking_timestamp",
    except_column_list=["booking_timestamp"],
    stored_as_scd_type=1
)


# ==================================================
# Dim Payment - SCD Type 1
# ==================================================

@dp.temporary_view
@dp.expect_or_drop("valid_payment_id", "payment_method_id IS NOT NULL")
@dp.expect_or_drop("valid_sequence", "booking_timestamp IS NOT NULL")
def dim_payment_view():
    df = spark.readStream.table("uber.silver.silver_obt")

    return df.select(
        "payment_method_id",
        "payment_method",
        "is_card",
        "requires_auth",
        "booking_timestamp"
    )


dp.create_streaming_table("uber.gold.dim_payment")

dp.create_auto_cdc_flow(
    target="uber.gold.dim_payment",
    source="dim_payment_view",
    keys=["payment_method_id"],
    sequence_by="booking_timestamp",
    except_column_list=["booking_timestamp"],
    stored_as_scd_type=1
)


# ==================================================
# Dim Booking - SCD Type 1
# ==================================================

@dp.temporary_view
@dp.expect_or_drop("valid_ride_id", "ride_id IS NOT NULL")
@dp.expect_or_drop("valid_sequence", "booking_timestamp IS NOT NULL")
def dim_booking_view():
    df = spark.readStream.table("uber.silver.silver_obt")

    return df.select(
        "ride_id",
        "confirmation_number",
        "dropoff_location_id",
        "ride_status_id",
        "dropoff_city_id",
        "cancellation_reason_id",
        "dropoff_address",
        "dropoff_latitude",
        "dropoff_longitude",
        "booking_timestamp",
        "dropoff_timestamp",
        "pickup_address",
        "pickup_latitude",
        "pickup_longitude",
        "pickup_location_id"
    )


dp.create_streaming_table("uber.gold.dim_booking")

dp.create_auto_cdc_flow(
    target="uber.gold.dim_booking",
    source="dim_booking_view",
    keys=["ride_id"],
    sequence_by="booking_timestamp",
    stored_as_scd_type=1
)


# ==================================================
# Dim Location - SCD Type 2
# ==================================================

@dp.temporary_view
@dp.expect_or_drop("valid_city_id", "pickup_city_id IS NOT NULL")
@dp.expect_or_drop("valid_city_timestamp", "city_updated_at IS NOT NULL")
def dim_location_view():
    df = spark.readStream.table("uber.silver.silver_obt")

    df = df.select(
        "pickup_city_id",
        "pickup_city",
        "city_updated_at",
        "region",
        "state"
    )

    return df.dropDuplicates(
        subset=["pickup_city_id", "city_updated_at"]
    )


dp.create_streaming_table("uber.gold.dim_location")

dp.create_auto_cdc_flow(
    target="uber.gold.dim_location",
    source="dim_location_view",
    keys=["pickup_city_id"],
    sequence_by="city_updated_at",
    stored_as_scd_type=2
)


# ==================================================
# Fact Table - SCD Type 1
# Grain: One Row per Ride
# ==================================================

@dp.temporary_view
@dp.expect_or_drop("valid_ride_id", "ride_id IS NOT NULL")
@dp.expect_or_drop("valid_sequence", "booking_timestamp IS NOT NULL")
@dp.expect("valid_passenger_id", "passenger_id IS NOT NULL")
@dp.expect("valid_driver_id", "driver_id IS NOT NULL")
@dp.expect("valid_vehicle_id", "vehicle_id IS NOT NULL")
@dp.expect("valid_payment_id", "payment_method_id IS NOT NULL")
@dp.expect("valid_city_id", "pickup_city_id IS NOT NULL")
@dp.expect("valid_total_fare", "total_fare >= 0")
@dp.expect("valid_distance", "distance_miles >= 0")
@dp.expect("valid_duration", "duration_minutes >= 0")
def fact_view():
    df = spark.readStream.table("uber.silver.silver_obt")

    return df.select(
        "ride_id",
        "pickup_city_id",
        "payment_method_id",
        "driver_id",
        "passenger_id",
        "vehicle_id",
        "distance_miles",
        "duration_minutes",
        "base_fare",
        "distance_fare",
        "time_fare",
        "surge_multiplier",
        "total_fare",
        "tip_amount",
        "rating",
        "base_rate",
        "per_mile",
        "per_minute",
        "booking_timestamp"
    )


dp.create_streaming_table("uber.gold.fact")

dp.create_auto_cdc_flow(
    target="uber.gold.fact",
    source="fact_view",
    keys=["ride_id"],
    sequence_by="booking_timestamp",
    stored_as_scd_type=1
)