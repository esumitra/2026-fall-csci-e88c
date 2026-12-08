package org.cscie88c.clusteranalytics.presentation

import java.nio.charset.StandardCharsets
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object ResultExporter {
  // Write each flat result table in both analytical and spreadsheet-friendly formats.
  def write(df: DataFrame, path: String): Unit = {
    df.write.mode("errorifexists").parquet(s"$path/parquet")
    df.write.mode("errorifexists").option("header", "true").csv(s"$path/csv")
  }

  // Write UTF-8 reports and completion markers to local or Hadoop-compatible storage.
  def writeText(spark: SparkSession, path: String, text: String): Unit = {
    val file = new Path(path)
    val fs = file.getFileSystem(spark.sparkContext.hadoopConfiguration)
    val stream = fs.create(file, false)
    try stream.write(text.getBytes(StandardCharsets.UTF_8)) finally stream.close()
  }

  private def escape(s: String): String =
    s.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;").replace("\"", "&quot;")

  // Render bounded SVG charts directly from Gold results; no plotting dependency needed.
  def report(windows: DataFrame, machines: DataFrame, summary: DataFrame, path: String): Unit = {
    val settings = summary.collect().map(r =>
      s"<tr><td>${escape(r.getString(0))}</td><td>${escape(r.getString(1))}</td></tr>").mkString
    val charts = machines.orderBy(desc("pressure_rate"), asc("machine_id")).limit(5).collect().map { machine =>
      val id = machine.getAs[String]("machine_id")
      val rows = windows.filter(col("machine_id") === id).orderBy("window_start_sec").limit(500).collect()
      val start = rows.head.getAs[Long]("window_start_sec")
      val span = math.max(300L, rows.last.getAs[Long]("window_start_sec") - start)
      // Split at missing windows so the chart does not draw lines across absent data.
      val segments = rows.foldLeft(Vector.empty[Vector[org.apache.spark.sql.Row]]) { (groups, row) =>
        if (groups.isEmpty || row.getAs[Long]("window_start_sec") -
          groups.last.last.getAs[Long]("window_start_sec") != 300) groups :+ Vector(row)
        else groups.init :+ (groups.last :+ row)
      }
      def lines(metric: String, color: String): String = segments.map { segment =>
        val points = segment.map { row =>
          val x = 45 + 700.0 * (row.getAs[Long]("window_start_sec") - start) / span
          val y = 220 - 2 * row.getAs[Double](metric)
          f"$x%.2f,$y%.2f"
        }.mkString(" ")
        s"""<polyline points="$points" fill="none" stroke="$color" stroke-width="2"/>"""
      }.mkString
      val pressurePoints = rows.filter(_.getAs[Boolean]("pressure")).map { row =>
        val x = 45 + 700.0 * (row.getAs[Long]("window_start_sec") - start) / span
        f"""<circle cx="$x%.2f" cy="230" r="3" fill="#b71c1c"/>"""
      }.mkString
      s"""<h2>${escape(id)}</h2><p>Pressure rate: ${machine.getAs[Double]("pressure_rate")};
        first ${rows.length} observed windows shown. Blue CPU; orange memory; red dots mark pressure windows.</p>
        <svg viewBox="0 0 800 270" role="img" aria-label="CPU and memory percentages">
        <path d="M45 20V220H745" stroke="black" fill="none"/>
        <text x="5" y="25">100%</text><text x="15" y="225">0%</text>
        <text x="45" y="255">Elapsed seconds $start</text>
        <text x="600" y="255">${start + span}</text>
        ${lines("avg_cpu", "#1565c0")}${lines("avg_memory", "#d55e00")}$pressurePoints</svg>"""
    }.mkString
    val html = s"""<!doctype html><html lang="en"><meta charset="utf-8">
      <title>Cluster resource analytics</title>
      <style>body{font:16px sans-serif;max-width:1000px;margin:40px auto;padding:0 20px}
      td{border:1px solid #ddd;padding:6px}table{border-collapse:collapse}svg{width:100%}</style>
      <h1>Cluster resource analytics</h1><p>Observed resource patterns, not confirmed failures.
      Sparse windows are identified in the exported metrics.</p><table>$settings</table>$charts</html>"""
    writeText(windows.sparkSession, path, html)
  }
}
