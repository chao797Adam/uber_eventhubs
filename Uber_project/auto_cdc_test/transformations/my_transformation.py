from pyspark import pipelines as dp

@dp.view
def driver_view():
    return spark.readStream.table("uber.cdc_test.driver_source")

dp.create_streaming_table("driver_target")

dp.create_auto_cdc_flow(
    target="driver_target",
    source="driver_view",
    keys=["driver_id"],
    sequence_by="updated_at",
    stored_as_scd_type=1
)