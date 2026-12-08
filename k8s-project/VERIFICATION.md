# Verification

Environment: Scala 2.13.16, Spark 4.0.1, Java 21, ScalaTest 3.2.19.

- All seven application files compiled with the Scala compiler supplied with Spark.
- All 14 tests across six suites passed.
- Gold rule tests also passed under a direct Java test runner.
- ClusterJob completed an end-to-end fixture run with 16 accepted observations,
  3 rejected observations, 1 removed duplicate and 6 machine-window rows.
- Metadata was unmatched for 4 fixture observations; 3 invalid optional values became null.
- An identical second fixture run completed and reported zero changed baseline windows.
- Parquet, CSV, the HTML report and the pipeline completion marker were written successfully.
- The collection script passed bash syntax checking; production archives were not downloaded.