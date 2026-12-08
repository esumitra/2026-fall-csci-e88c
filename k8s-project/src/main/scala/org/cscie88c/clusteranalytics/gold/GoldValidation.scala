package org.cscie88c.clusteranalytics.gold

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.NumericType

object GoldValidation {
  // Fail on duplicate or null business keys before publishing results.
  def uniqueKeys(df: DataFrame, keys: Seq[String]): Unit = {
    require(df.filter(keys.map(n => col(n).isNull).reduce(_ || _)).limit(1).count() == 0,
      s"Null key: ${keys.mkString(",")}")
    require(df.groupBy(keys.map(col): _*).count().filter(col("count") > 1).limit(1).count() == 0,
      s"Duplicate key: ${keys.mkString(",")}")
  }

  // Reconcile the input count with the sum of all window sample counts.
  def reconcile(df: DataFrame, expected: Long): Unit = {
    val actual = df.agg(coalesce(sum("sample_count"), lit(0L))).first().getLong(0)
    require(actual == expected, s"Sample count mismatch: $actual != $expected")
  }

  // Return only changed machine-window rows; counts, keys and flags must match exactly.
  def compareRuns(current: DataFrame, previous: DataFrame, tolerance: Double = 1e-8): DataFrame = {
    require(!tolerance.isNaN && !tolerance.isInfinity && tolerance >= 0, "Invalid tolerance")
    val keys = Seq("machine_id", "window_start_sec")
    require(current.schema.fields.map(f => (f.name, f.dataType)).toSeq ==
      previous.schema.fields.map(f => (f.name, f.dataType)).toSeq, "Run schemas differ")
    uniqueKeys(current, keys)
    uniqueKeys(previous, keys)
    val measures = current.schema.fields.filterNot(f => keys.contains(f.name))
    val differences = measures.map { f =>
      val a = col(s"c.${f.name}"); val b = col(s"p.${f.name}")
      if (f.dataType.isInstanceOf[NumericType] &&
        (f.dataType.typeName == "double" || f.dataType.typeName == "float"))
        when(a.isNull || b.isNull, !a.eqNullSafe(b)).otherwise((isnan(a) =!= isnan(b)) || abs(a - b) > tolerance)
      else !a.eqNullSafe(b)
    }
    current.withColumn("_present", lit(true)).alias("c")
      .join(previous.withColumn("_present", lit(true)).alias("p"), keys, "full_outer")
      .filter(col("c._present").isNull || col("p._present").isNull || differences.reduce(_ || _))
      .select((keys.map(col) ++ Seq(
        col("c._present").isNotNull.as("in_current"),
        col("p._present").isNotNull.as("in_previous"),
        to_json(struct(current.columns.map(n => col(s"c.$n")): _*)).as("current_values"),
        to_json(struct(previous.columns.map(n => col(s"p.$n")): _*)).as("previous_values"))): _*)
  }
}
