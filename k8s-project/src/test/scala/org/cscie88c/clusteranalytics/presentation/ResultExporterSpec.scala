package org.cscie88c.clusteranalytics.presentation

import java.nio.file.Files
import org.cscie88c.clusteranalytics.SparkTestSupport
import org.cscie88c.clusteranalytics.gold.{GoldKpis, GoldRules}

class ResultExporterSpec extends SparkTestSupport {
  test("CSV and Parquet exports preserve result counts and report renders") {
    val data = GoldRules(GoldKpis.windowMetrics(prepared))
    val directory = Files.createTempDirectory("cluster-exports")
    val output = directory.resolve("windows").toString
    ResultExporter.write(data, output)
    assert(spark.read.parquet(s"$output/parquet").count() == data.count())
    assert(spark.read.option("header", "true").csv(s"$output/csv").count() == data.count())
    import spark.implicits._
    val summary = Seq("validation" -> "passed").toDF("metric", "value")
    val report = directory.resolve("report.html")
    ResultExporter.report(data, GoldKpis.machineSummary(data), summary, report.toString)
    val html = new String(Files.readAllBytes(report), java.nio.charset.StandardCharsets.UTF_8)
    assert(html.contains("<svg") && html.contains("m_1") && html.contains("passed"))
    intercept[org.apache.spark.sql.AnalysisException] { ResultExporter.write(data, output) }
  }
}
