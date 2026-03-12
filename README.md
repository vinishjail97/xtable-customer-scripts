# XTable Customer Scripts

Standalone Spark jobs for [Apache XTable](https://xtable.apache.org/) customer workflows.

## Jobs

### DeltaHudiCountValidatorJob

Validates that a Hudi table (sync target) matches its source Delta table in record count after an XTable sync. Both Delta and Hudi live at the **same base path**.

#### How it works

1. Reads a `.properties` file (local or S3) — one `key=<basePath>` pair per line
2. For each base path, extracts `XTABLE_METADATA` from the Delta snapshot config
3. Counts Delta records at latest state
4. Counts Hudi records at `as.of.instant = sourceIdentifier` (the Hudi commit instant captured during sync)
5. Logs `INFO` on match, `ERROR` on mismatch

#### Build

```bash
./gradlew shadowJar
# Output: build/libs/xtable-customer-scripts-1.0.0-all.jar
```

#### Usage

Create a `.properties` file with one base path per line:

```properties
table1=s3://my-bucket/tables/orders
table2=s3://my-bucket/tables/customers
```

Submit with `spark-submit`:

```bash
spark-submit \
  --class org.apache.xtable.sparkjobs.DeltaHudiCountValidatorJob \
  --packages io.delta:delta-spark_2.12:3.3.2,org.apache.hudi:hudi-spark3.5-bundle_2.12:0.15.0 \
  --conf "spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension" \
  --conf "spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog" \
  --conf "spark.serializer=org.apache.spark.serializer.KryoSerializer" \
  build/libs/xtable-customer-scripts-1.0.0-all.jar \
  --inputPropertiesPath s3://my-bucket/config/tables.properties
```

#### Dependencies

| Dependency | Version |
|---|---|
| Apache Spark | 3.5.2 |
| Delta Lake | 3.3.2 |
| Apache Hudi | 0.15.0 |
| Scala | 2.12 |

Spark, Delta, and Hudi are `compileOnly` — provided by the cluster at runtime.
