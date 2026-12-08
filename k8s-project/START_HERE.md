# Cluster resource analytics

Seven Scala application files implement Bronze, Silver, Gold and Presentation.
Tested with Scala 2.13.16, Spark 4.0.1, Java 21 and ScalaTest 3.2.19.

All sbt commands below use the project ID, `k8sProject`.
The Spark dependency is provided by spark-submit at runtime.

## 2. Test and package

From the repository root:

```bash
sbt 'k8sProject/test'
sbt 'k8sProject/package'
```

Tests use only the included fixtures. They do not download or process the production dataset.
No separate build.sbt is needed inside k8s-project when it is an sbt subproject.

## 3. Running the small example

The build setting above writes `k8s-project/target/cluster-analytics.jar`.
The spark-submit installed run locally and inside the existing Spark Docker container.
All paths are visible inside the container when using Docker.

```bash
APP_JAR="k8s-project/target/cluster-analytics.jar"

spark-submit --master 'local[2]' \
  --conf spark.sql.shuffle.partitions=4 \
  --class org.cscie88c.clusteranalytics.ClusterJob \
  "$APP_JAR" \
  k8s-project/src/test/resources/fixtures/machine_usage.csv \
  k8s-project/src/test/resources/fixtures/machine_meta.csv \
  data/alibaba/fixture-run-1 0 1800 0
```

The fixture run accepts 16 unique observations, rejects 3 usage rows, removes 1 duplicate,
and produces 6 machine-window rows. Metadata is unmatched for 4 observations.
The final `0` disables the production minimum for this small example only.
Open `data/alibaba/fixture-run-1/presentation/report.html` in a browser after completion.

## 4. Download and run real data

```bash
bash k8s-project/scripts/download_data.sh
```

The script downloads about 1.8 GB compressed plus a small metadata archive, verifies the published checksums,
and extracts the files. Extraction requires additional space. It stops if extracted files already exist.
No production data is included in this package.

```bash
spark-submit --master 'local[2]' --driver-memory 4g \
  --conf spark.sql.shuffle.partitions=8 \
  --class org.cscie88c.clusteranalytics.ClusterJob \
  "$APP_JAR" \
  data/alibaba/raw/machine_usage.csv \
  data/alibaba/raw/machine_meta.csv \
  data/alibaba/production-run-1 0 7200 1000000
```

This selects usage timestamps in [0, 7200) elapsed seconds. Metadata history is read in full.
It fails if fewer than 1,000,000 valid unique observations remain. Increase the end time if needed.
Filtering reduces downstream work, but the initial reader still scans the supplied CSV input.
This production run has not been executed during verification.

## 5. Compare an identical run

This is run again with the same input paths and [start, end) interval, a new output directory,
and the previous machine-window Parquet directory as the final argument:

`presentation/run_changes` reports added, removed and changed machine-window rows.
An identical run should produce zero changed rows. Integer counts and flags compare exactly;
double values use an absolute tolerance of 1e-8. Parquet nullability changes are ignored.
Comparisons require the same inputs, interval and RuleConfig settings.

## Arguments and rules

Defaults: start=0, end=Double.MaxValue, minRows=1000000, no baseline.
The output directory must be new. The job refuses to overwrite an existing run.
A root `_COMPLETE` file means the pipeline checks and report export finished.
Individual Spark `_SUCCESS` files refer only to their own write, not the whole run.
Failed runs can contain partial files; choose a new output path for a retry.

GoldRules.scala holds the immutable RuleConfig defaults:

- Pressure: average CPU >= 80 OR average memory >= 90.
- Sustained pressure: the third and later adjacent flagged five-minute windows.
- Low utilization: average CPU < 10 AND average memory < 20.
- Abrupt change: absolute CPU difference > 30 percentage points in adjacent windows.
- Sparse window: fewer than 3 valid samples. Sparse windows remain included and flagged.

Change RuleConfig defaults to adjust thresholds; no extra configuration files are required.
CPU changes are signed in `cpu_change_pp`; the abrupt-change flag uses the absolute value.
Missing windows break consecutive sequences and are never replaced with zero.
Window means and percentiles describe samples, not time-weighted utilization or confirmed failures.
Usage timestamps use Double because Alibaba documents fractional seconds. Metadata timestamps use Long.

## Files and output

| File | Responsibility |
|---|---|
| ClusterJob.scala | Validate arguments, call stages, reconcile counts, publish results |
| bronze/BronzeIngestion.scala | Explicit CSV schemas, width/type checks, retained raw lines |
| silver/SilverPreparation.scala | Required values, optional cleanup, duplicates, temporal metadata joins |
| gold/GoldKpis.scala | Five-minute statistics, machine rankings, failure-domain averages |
| gold/GoldRules.scala | Threshold flags, three-window pressure, adjacent-window CPU changes |
| gold/GoldValidation.scala | Unique keys, count reconciliation, baseline comparison |
| presentation/ResultExporter.scala | CSV/Parquet writes, HTML/SVG report, completion marker |

Output layout:

```text
<new-output>/
  bronze/usage/                 parsed selected usage, including rejected rows
  bronze/metadata/              all parsed metadata
  silver/observations/          validated observations, partitioned by trace_day
  rejected/usage/{csv,parquet}/
  rejected/metadata/{csv,parquet}/
  gold/machine_window_metrics/{csv,parquet}/
  gold/machine_summary/{csv,parquet}/
  gold/failure_domain_summary/{csv,parquet}/
  presentation/rejection_summary/{csv,parquet}/
  presentation/run_summary/{csv,parquet}/
  presentation/run_changes/{csv,parquet}/   only when a baseline is supplied
  presentation/report.html
  _COMPLETE
```

CSV outputs are directories containing Spark part files. Parquet preserves types.
The HTML report shows the top five machines by observed pressure rate, with at most
500 windows per machine. It plots CPU and memory with red pressure markers and gaps where observations are missing.
Complete metrics for all machines remain in the exported tables.
Failure-domain summaries use sample-level metadata matches and preserve a separate unmatched group.

Parsing failures reject the whole row. Invalid required CPU/memory values reject the observation.
Invalid optional normalized values become null and contribute to optional_invalid_values.
mkpi is nonnegative, not a percentage. Conflicting keys are quarantined, not arbitrarily chosen.
Metadata versions with invalid capacity or keys are rejected; unmatched usage remains accepted.
Bronze selected_usage_rows includes malformed/invalid-timestamp rows for quality reporting.

## Sources

- https://github.com/alibaba/clusterdata/blob/master/cluster-trace-v2018/schema.txt
- https://github.com/alibaba/clusterdata/blob/master/cluster-trace-v2018/trace_2018.md
- https://github.com/alibaba/clusterdata/blob/master/cluster-trace-v2018/fetchData.sh
