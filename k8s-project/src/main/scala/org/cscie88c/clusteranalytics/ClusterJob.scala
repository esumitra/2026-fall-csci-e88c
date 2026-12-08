package org.cscie88c.clusteranalytics

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.cscie88c.clusteranalytics.bronze.BronzeIngestion
import org.cscie88c.clusteranalytics.silver.SilverPreparation
import org.cscie88c.clusteranalytics.gold.{GoldKpis, GoldRules, GoldValidation, RuleConfig}
import org.cscie88c.clusteranalytics.presentation.ResultExporter

object ClusterJob {
  // Run: usage.csv metadata.csv NEW_OUTPUT [startSec endSec minRows baselineParquet].
  def main(args: Array[String]): Unit = {
    require(args.length >= 3 && args.length <= 7,
      "Usage: ClusterJob <usage.csv> <metadata.csv> <newOutput> [startSec] [endSec] [minRows] [baselineParquet]")
    val start = args.lift(3).map(_.toDouble).getOrElse(0.0)
    val end = args.lift(4).map(_.toDouble).getOrElse(Double.MaxValue)
    val minRows = args.lift(5).map(_.toLong).getOrElse(1000000L)
    require(start >= 0 && end > start && !end.isInfinity && minRows >= 0, "Invalid interval or minimum rows")
    val cfg = RuleConfig()
    val spark = SparkSession.builder().appName("ClusterAnalytics").getOrCreate()
    import spark.implicits._
    try {
      val output = new Path(args(2))
      val fs = output.getFileSystem(spark.sparkContext.hadoopConfiguration)
      require(!fs.exists(output), "Output already exists; choose a new run directory")
      require(fs.mkdirs(output), "Cannot create output directory")
      val usage = BronzeIngestion.read(spark, args(0), BronzeIngestion.usageSchema)
        // Retain malformed and invalid timestamps for reporting, even outside the selection.
        .filter(col("reject_reason").isNotNull || col("time_stamp").isNull ||
          isnan(col("time_stamp")) || abs(col("time_stamp")) > Double.MaxValue ||
          col("time_stamp") < 0 || (col("time_stamp") >= start && col("time_stamp") < end))
        .cache()
      val metadata = BronzeIngestion.read(spark, args(1), BronzeIngestion.metadataSchema).cache()
      usage.write.parquet(s"${args(2)}/bronze/usage")
      metadata.write.parquet(s"${args(2)}/bronze/metadata")
      val clean = SilverPreparation.cleanUsage(usage)
      val meta = SilverPreparation.cleanMetadata(metadata)
      val silver = SilverPreparation.enrich(clean.accepted, meta.accepted).cache()
      val accepted = silver.count()
      require(accepted > 0 && accepted >= minRows, s"Only $accepted valid observations; minimum is $minRows")
      GoldValidation.uniqueKeys(silver, Seq("machine_id", "time_stamp"))
      require(accepted == clean.accepted.count(), "Metadata join changed the observation count")
      silver.write.partitionBy("trace_day").parquet(s"${args(2)}/silver/observations")
      ResultExporter.write(clean.rejected, s"${args(2)}/rejected/usage")
      ResultExporter.write(meta.rejected, s"${args(2)}/rejected/metadata")
      val usageCount = usage.count()
      val metaCount = metadata.count()
      val rejected = clean.rejected.count()
      val metaRejected = meta.rejected.count()
      require(usageCount == accepted + rejected + clean.duplicates, "Usage reconciliation failed")
      require(metaCount == meta.accepted.count() + metaRejected + meta.duplicates, "Metadata reconciliation failed")
      val windows = GoldRules(GoldKpis.windowMetrics(silver), cfg).cache()
      GoldValidation.uniqueKeys(windows, Seq("machine_id", "window_start_sec"))
      GoldValidation.reconcile(windows, accepted)
      val machines = GoldKpis.machineSummary(windows).cache()
      val domains = GoldKpis.domainSummary(silver)
      ResultExporter.write(windows, s"${args(2)}/gold/machine_window_metrics")
      ResultExporter.write(machines, s"${args(2)}/gold/machine_summary")
      ResultExporter.write(domains, s"${args(2)}/gold/failure_domain_summary")
      val quality = clean.rejected.groupBy("reject_reason").count().withColumn("source", lit("usage"))
        .unionByName(meta.rejected.groupBy("reject_reason").count().withColumn("source", lit("metadata")))
      ResultExporter.write(quality, s"${args(2)}/presentation/rejection_summary")
      val changes = args.lift(6).map { baseline =>
        val differences = GoldValidation.compareRuns(windows, spark.read.parquet(baseline)).cache()
        val count = differences.count()
        ResultExporter.write(differences, s"${args(2)}/presentation/run_changes")
        differences.unpersist()
        count
      }
      val summary = Seq(
        "usage_path" -> args(0), "metadata_path" -> args(1),
        "start_sec_inclusive" -> start.toString, "end_sec_exclusive" -> end.toString,
        "min_rows" -> minRows.toString, "rules" -> cfg.toString,
        "window_seconds" -> "300", "selected_usage_rows" -> usageCount.toString,
        "accepted_usage_rows" -> accepted.toString, "rejected_usage_rows" -> rejected.toString,
        "duplicate_usage_rows" -> clean.duplicates.toString, "metadata_rows" -> metaCount.toString,
        "rejected_metadata_rows" -> metaRejected.toString, "duplicate_metadata_rows" -> meta.duplicates.toString,
        "metadata_unmatched_rows" -> silver.filter(!col("metadata_matched")).count().toString,
        "optional_invalid_values" -> silver.agg(sum("optional_invalid_count")).first().getLong(0).toString,
        "observed_windows" -> windows.count().toString,
        "sparse_windows" -> windows.filter(col("sparse_window")).count().toString,
        "changed_baseline_windows" -> changes.map(_.toString).getOrElse("not_compared"),
        "validation" -> "passed"
      ).toDF("metric", "value")
      ResultExporter.write(summary, s"${args(2)}/presentation/run_summary")
      ResultExporter.report(windows, machines, summary, s"${args(2)}/presentation/report.html")
      ResultExporter.writeText(spark, s"${args(2)}/_COMPLETE", "Validation passed\n")
      summary.show(false)
    } finally spark.stop()
  }
}
