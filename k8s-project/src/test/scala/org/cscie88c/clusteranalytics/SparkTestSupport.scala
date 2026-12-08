package org.cscie88c.clusteranalytics

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite
import org.cscie88c.clusteranalytics.bronze.BronzeIngestion
import org.cscie88c.clusteranalytics.silver.SilverPreparation

trait SparkTestSupport extends AnyFunSuite with BeforeAndAfterAll {
  protected lazy val spark: SparkSession = SparkSession.builder()
    .master("local[2]").appName(getClass.getSimpleName)
    .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "2")
    .config("spark.driver.host", "127.0.0.1").getOrCreate()

  protected def fixture(name: String): String = {
    val file = java.nio.file.Files.createTempFile("cluster-fixture-", ".csv")
    file.toFile.deleteOnExit()
    val input = getClass.getResourceAsStream(s"/fixtures/$name")
    try java.nio.file.Files.copy(input, file, java.nio.file.StandardCopyOption.REPLACE_EXISTING)
    finally input.close()
    file.toString
  }

  protected def usage: DataFrame =
    BronzeIngestion.read(spark, fixture("machine_usage.csv"), BronzeIngestion.usageSchema)

  protected def metadata: DataFrame =
    BronzeIngestion.read(spark, fixture("machine_meta.csv"), BronzeIngestion.metadataSchema)

  protected def prepared: DataFrame = SilverPreparation.enrich(
    SilverPreparation.cleanUsage(usage).accepted,
    SilverPreparation.cleanMetadata(metadata).accepted)

  override protected def afterAll(): Unit =
    try spark.stop() finally super.afterAll()
}
