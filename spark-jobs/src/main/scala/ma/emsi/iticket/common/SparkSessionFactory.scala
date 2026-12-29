package ma.emsi.iticket.common

import org.apache.spark.sql.SparkSession

object SparkSessionFactory {
  def get(appName: String): SparkSession = {
    val b = SparkSession.builder().appName(s"iticket-$appName")
      .config("spark.sql.session.timeZone", "UTC")
    if (Config.lakeFormat == "delta") {
      b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
       .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    }
    val spark = b.getOrCreate()
    spark.sparkContext.setLogLevel(sys.env.getOrElse("ITICKET_LOG_LEVEL", "WARN"))
    spark
  }
}
