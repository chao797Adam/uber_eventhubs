# Uber Real-Time Data Engineering Project

An end-to-end hybrid batch and streaming data engineering project using Azure Event Hubs, Azure Data Factory, ADLS Gen2 and Databricks Free Edition. The solution combines historical and real-time ride data, implements a Medallion Architecture and delivers a Gold star schema using Lakeflow Spark Declarative Pipelines and AUTO CDC.

## 1. Architecture

```mermaid
flowchart LR
    subgraph Sources
        GH[GitHub JSON datasets]
        API[FastAPI ride generator]
    end
    subgraph Azure
        ADF[Azure Data Factory]
        ADLS[ADLS Gen2]
        EH[Azure Event Hubs]
    end
    subgraph Databricks[Databricks Free Edition]
        subgraph Bronze
            BULK[bulk_rides]
            MAP[6 reference tables]
            RAW[rides_raw]
            STG[stg_rides]
        end
        subgraph Silver
            OBT[silver_obt]
        end
        subgraph Gold
            DIM[6 dimensions]
            FACT[fact]
        end
    end
    GH --> ADF --> ADLS
    ADLS -->|SAS and Blob SDK| BULK
    ADLS -->|SAS and Blob SDK| MAP
    API --> EH -->|Kafka| RAW
    BULK -->|Append flow| STG
    RAW -->|Append flow| STG
    STG --> OBT
    MAP -->|Stream-static joins| OBT
    OBT -->|AUTO CDC| DIM
    OBT -->|AUTO CDC| FACT
```

## 2. Technology Stack

| Technology | Purpose |
|---|---|
| Python / FastAPI | Simulated ride event generation |
| Azure Event Hubs / Kafka | Streaming ingestion |
| Azure Data Factory | Metadata-driven batch ingestion |
| ADLS Gen2 | Raw JSON storage |
| Azure Blob Storage SDK / SAS | Storage access without External Locations |
| Databricks Free Edition / Unity Catalog | Managed data platform |
| PySpark / Spark SQL / Delta Lake | Data transformation and storage |
| Lakeflow Spark Declarative Pipelines | Streaming flows, dependencies and expectations |
| AUTO CDC | SCD Type 1 and Type 2 processing |

## 3. Batch and Streaming Ingestion

### 3.1 Metadata-driven batch ingestion

ADF uses Lookup, ForEach and Copy activities to ingest seven JSON datasets from GitHub into ADLS Gen2. A Databricks notebook reads the files using the Azure Blob Storage SDK and SAS authentication, then writes managed Delta tables under `uber.bronze`.

| Bronze batch table | Purpose |
|---|---|
| bulk_rides | Historical ride records |
| map_vehicle_makes | Vehicle manufacturers |
| map_vehicle_types | Vehicle types and rates |
| map_ride_statuses | Ride status lookup |
| map_payment_methods | Payment lookup |
| map_cities | City, state and region lookup |
| map_cancellation_reasons | Cancellation lookup |

### 3.2 Streaming ingestion

The FastAPI application publishes simulated ride events to Azure Event Hubs (`ubertopic`). A Kafka batch read validates connectivity before the production streaming flow is configured. The streaming flow consumes Kafka messages and casts their binary payload to a JSON string in `rides_raw`.

Connection credentials and SAS tokens are not included in this README.

## 4. Bronze — Multiple Append Flows

Historical and streaming rides are combined into `uber.bronze.stg_rides`. The historical timestamp is cast to the expected type, while streaming JSON is parsed using an explicit 43-column `rides_schema` defined in the pipeline.

```python
from pyspark import pipelines as dp
from pyspark.sql.functions import col, from_json

dp.create_streaming_table("stg_rides")

@dp.append_flow(target="stg_rides")
def rides_bulk():
    return spark.readStream.table("bulk_rides").withColumn(
        "booking_timestamp", col("booking_timestamp").cast("timestamp")
    )

@dp.append_flow(target="stg_rides")
def rides_stream():
    return (
        spark.readStream.table("rides_raw")
        .withColumn("parsed_rides", from_json(col("rides"), rides_schema))
        .select("parsed_rides.*")
    )
```

Both flows append compatible records to the same target with independently managed streaming progress.

## 5. Silver — One Big Table (OBT)

The Silver streaming table enriches ride records using six static reference tables. The final table is located at `uber.silver.silver_obt`.

```sql
CREATE OR REFRESH STREAMING TABLE uber.silver.silver_obt AS
SELECT s.*,
    vm.vehicle_make,
    vt.vehicle_type, vt.description, vt.base_rate, vt.per_mile, vt.per_minute,
    rs.ride_status, rs.is_completed,
    pm.payment_method, pm.is_card, pm.requires_auth,
    c.city AS pickup_city, c.state, c.region,
    c.updated_at AS city_updated_at,
    cr.cancellation_reason
FROM STREAM(uber.bronze.stg_rides)
WATERMARK booking_timestamp DELAY OF INTERVAL 3 MINUTES s
LEFT JOIN uber.bronze.map_vehicle_makes vm ON s.vehicle_make_id = vm.vehicle_make_id
LEFT JOIN uber.bronze.map_vehicle_types vt ON s.vehicle_type_id = vt.vehicle_type_id
LEFT JOIN uber.bronze.map_ride_statuses rs ON s.ride_status_id = rs.ride_status_id
LEFT JOIN uber.bronze.map_payment_methods pm ON s.payment_method_id = pm.payment_method_id
LEFT JOIN uber.bronze.map_cities c ON s.pickup_city_id = c.city_id
LEFT JOIN uber.bronze.map_cancellation_reasons cr ON s.cancellation_reason_id = cr.cancellation_reason_id;
```

The watermark specifies event-time lateness for applicable stateful operations; it does not cause static reference changes to reprocess existing rides.

### Silver row-count validation

```sql
SELECT 'stg_rides' AS table_name, COUNT(*) AS total_rows
FROM uber.bronze.stg_rides
UNION ALL
SELECT 'silver_obt', COUNT(*)
FROM uber.silver.silver_obt;
```

Both tables contained **2,007 rows** at this validation stage. The screenshot was captured before the OBT was moved from the Bronze schema to the Silver schema; the query above uses the final location.

![Silver OBT data validation](assets/silver_obt_data_validation.webp)

## 6. Gold — Star Schema and AUTO CDC

The Gold layer contains six dimensions and one fact table under `uber.gold`.

```mermaid
flowchart TD
    B[dim_booking] -->|ride_id| F[fact]
    D[dim_driver] -->|driver_id| F
    P[dim_passenger] -->|passenger_id| F
    V[dim_vehicle] -->|vehicle_id| F
    PM[dim_payment] -->|payment_method_id| F
    L[dim_location - SCD2] -->|pickup_city_id| F
```

| Table | Join identifier | CDC type |
|---|---|---|
| dim_booking | ride_id | SCD1 |
| dim_driver | driver_id | SCD1 |
| dim_passenger | passenger_id | SCD1 |
| dim_vehicle | vehicle_id | SCD1 |
| dim_payment | payment_method_id | SCD1 |
| dim_location | pickup_city_id | SCD2 |
| fact | Ride and dimension identifiers | SCD1 |

The fact contains ride identifiers and numerical measures such as distance, duration, fare, tip and rating. AUTO CDC maintains the latest records for SCD1 targets and preserves version history for the SCD2 location dimension.

### Location AUTO CDC

```python
dp.create_streaming_table("uber.gold.dim_location")
dp.create_auto_cdc_flow(
    target="uber.gold.dim_location",
    source="dim_location_view",
    keys=["pickup_city_id"],
    sequence_by="city_updated_at",
    stored_as_scd_type=2
)
```

### Data quality expectations

Expectations are defined on Gold source views to validate critical identifiers and sequencing attributes and monitor selected fact attributes. A successful pipeline run alone does not prove that every record passed its expectations.

During initial development, null city timestamps prevented location records from passing validation. Populating the Bronze timestamps and selectively refreshing the affected Silver and Gold tables resolved the initial-load issue. Subsequent SCD2 testing uses normal incremental execution, not full refresh.

### Full pipeline lineage

![Full Lakeflow pipeline lineage](assets/full_lineage.webp)

The graph shows the streaming source, historical append flow, six mapping tables, Silver OBT and all seven Gold targets, with no displayed pipeline errors or warnings.

## 7. Incremental SCD Type 2 Validation

### 7.1 Simulate reference data changes

Because the original GitHub source is not owned by this project, city changes are simulated directly in the Bronze Delta table. The following SQL illustrates the update used for four city identifiers:

```sql
UPDATE uber.bronze.map_cities
SET city = CONCAT(city, ' Updated'),
    updated_at = current_timestamp()
WHERE city_id IN (1, 3, 4, 5);
```

Generate new rides using FastAPI and run the pipeline incrementally. In this ride-driven stream-static architecture, a static city update is propagated only when a matching new ride is processed. A static update alone does not rewrite existing Silver rows.

### 7.2 Silver incremental validation

```sql
SELECT pickup_city_id, pickup_city, city_updated_at, COUNT(*) AS total_rows
FROM uber.silver.silver_obt
WHERE pickup_city_id IN (4, 5)
GROUP BY pickup_city_id, pickup_city, city_updated_at
ORDER BY pickup_city_id, city_updated_at;
```

| City ID | City version | Rows |
|---:|---|---:|
| 4 | Houston | 217 |
| 4 | Houston Updated | 3 |
| 5 | Phoenix | 198 |
| 5 | Phoenix Updated | 1 |

![Silver incremental validation](assets/scd2_silver_incremental_validation.webp)

Four newly enriched rides carry the updated city names, while existing rides retain their original attributes.

### 7.3 Gold SCD2 history validation

```sql
SELECT pickup_city_id, pickup_city, city_updated_at, __START_AT, __END_AT
FROM uber.gold.dim_location
WHERE pickup_city_id IN (4, 5)
ORDER BY pickup_city_id, __START_AT;
```

![SCD2 history validation](assets/scd2_validation.webp)

Both Houston and Phoenix have two versions. The original versions are closed at the new sequence timestamp (`2026-12-04 13:58:48.905 UTC`), and the updated versions have `__END_AT IS NULL`. This confirms incremental SCD2 history preservation for the two tested cities.

## 8. Fan-out Prevention

Joining the fact table to all versions of the location dimension using only the business key produces multiple matches.

```sql
SELECT COUNT(*) AS joined_rows
FROM uber.gold.fact f
LEFT JOIN uber.gold.dim_location l
    ON f.pickup_city_id = l.pickup_city_id;
```

![SCD2 fan-out validation](assets/gold_scd2_fan_out_validation.webp)

The join returned 2,437 rows instead of 2,018. The additional 419 rows would inflate additive measures if aggregated without correction.

For current-state reporting, restrict the join to the active dimension version:

```sql
SELECT COUNT(*) AS joined_rows
FROM uber.gold.fact f
LEFT JOIN uber.gold.dim_location l
    ON f.pickup_city_id = l.pickup_city_id
    AND l.__END_AT IS NULL;
```

| Validation | Rows |
|---|---:|
| Original fact | 2,018 |
| Unfiltered location join | 2,437 |
| Current-version location join | 2,018 |
| Extra rows removed | 419 |

The final seven-table validation below also demonstrates row-count preservation with the current-version filter. Historical point-in-time reporting would instead require an appropriate temporal join or a version-specific dimension key.

## 9. Final Star Schema Validation

Validate all six dimension relationships and ensure the joined result preserves the fact row count.

```sql
WITH joined AS (
    SELECT f.ride_id,
        b.ride_id AS booking_match,
        d.driver_id AS driver_match,
        p.passenger_id AS passenger_match,
        v.vehicle_id AS vehicle_match,
        pm.payment_method_id AS payment_match,
        l.pickup_city_id AS location_match
    FROM uber.gold.fact f
    LEFT JOIN uber.gold.dim_booking b ON f.ride_id = b.ride_id
    LEFT JOIN uber.gold.dim_driver d ON f.driver_id = d.driver_id
    LEFT JOIN uber.gold.dim_passenger p ON f.passenger_id = p.passenger_id
    LEFT JOIN uber.gold.dim_vehicle v ON f.vehicle_id = v.vehicle_id
    LEFT JOIN uber.gold.dim_payment pm ON f.payment_method_id = pm.payment_method_id
    LEFT JOIN uber.gold.dim_location l ON f.pickup_city_id = l.pickup_city_id
        AND l.__END_AT IS NULL
)
SELECT
    (SELECT COUNT(*) FROM uber.gold.fact) AS fact_rows,
    COUNT(*) AS joined_rows,
    COUNT(*) - COUNT(booking_match) AS missing_booking,
    COUNT(*) - COUNT(driver_match) AS missing_driver,
    COUNT(*) - COUNT(passenger_match) AS missing_passenger,
    COUNT(*) - COUNT(vehicle_match) AS missing_vehicle,
    COUNT(*) - COUNT(payment_match) AS missing_payment,
    COUNT(*) - COUNT(location_match) AS missing_location
FROM joined;
```

![Gold star schema join validation](assets/gold_star_schema_join_validation.webp)

| Validation | Result | Status |
|---|---:|---|
| Fact rows | 2,018 | PASS |
| Joined rows | 2,018 | PASS |
| Missing booking | 0 | PASS |
| Missing driver | 0 | PASS |
| Missing passenger | 0 | PASS |
| Missing vehicle | 0 | PASS |
| Missing payment | 0 | PASS |
| Missing location | 0 | PASS |

The screenshot displays the first three missing-match counters; the remaining zero values were confirmed during execution. These checks establish relationship coverage and absence of join fan-out for the tested data, rather than enforced database foreign-key constraints.

## 10. Execution and Project Scope

The Lakeflow pipeline uses Triggered Mode with manual execution. Internal dependencies, streaming progress and CDC flows are managed by Lakeflow. Separate scheduled Lakeflow Jobs orchestration is outside the implemented scope.

The location history is ride-driven: independently capturing every reference-table change would require a dedicated dimension CDC or snapshot flow. A full refresh should not be used for routine incremental history validation because it can rebuild historical results.

## 11. Final Results

| Component | Outcome |
|---|---|
| Batch and streaming integration | Implemented |
| Silver row-count validation | 2,007 / 2,007 at initial validation |
| Gold star schema | 6 dimensions + 1 fact |
| Incremental SCD2 | Validated for Houston and Phoenix |
| Fan-out | Reproduced and corrected (419 extra rows) |
| Final fact rows | 2,018 |
| Missing dimension matches | 0 |

The project demonstrates hybrid ingestion, declarative streaming pipelines, incremental dimensional modelling, data quality checks and practical validation of analytical joins using Databricks Free Edition.

## 12. References

This project was inspired by the original Uber Data Engineering
project by Ansh Lamba, with implementation adaptations and
additional data validation.

- [Original YouTube Tutorial](https://www.youtube.com/watch?v=5KIbhHo6GJA)
- [Original GitHub Repository](https://github.com/anshlambagit/Uber_Data_Engineer_Project)
