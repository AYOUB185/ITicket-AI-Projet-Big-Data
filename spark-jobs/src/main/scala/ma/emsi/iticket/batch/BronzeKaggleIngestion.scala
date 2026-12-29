package ma.emsi.iticket.batch

import ma.emsi.iticket.common._
import org.apache.spark.sql.functions._

/**
 * Chemin batch — étape 1 : CSV Kaggle -> Bronze (brut, toutes colonnes en texte).
 * Idempotent : un même batch_id (dérivé de l'empreinte SHA-256 du fichier) remplace son lot.
 *
 * spark-submit --class ma.emsi.iticket.batch.BronzeKaggleIngestion app.jar \
 *   --file /data/raw/incident_event_log.csv --batch-id kaggle-<sha12> --sha256 <sha>
 */
object BronzeKaggleIngestion {
  def main(argv: Array[String]): Unit = {
    val a = Args.parse(argv)
    val spark = SparkSessionFactory.get("bronze-kaggle")
    val file = a("file"); val batchId = a("batch-id")

    val raw = spark.read
      .option("header", "true").option("inferSchema", "false")
      .option("mode", "PERMISSIVE").option("multiLine", "false")
      .option("columnNameOfCorruptRecord", "_corrupt_record")
      .csv(file)

    val bronze = raw
      .withColumn("_source_file", input_file_name())
      .withColumn("_file_sha256", lit(a.getOrElse("sha256", "unknown")))
      .withColumn("_row_id", monotonically_increasing_id())
      .withColumn("batch_id", lit(batchId))
      .withColumn("ingestion_ts", current_timestamp())

    Lake.replaceBatch(bronze, Config.Paths.bronzeKaggle, batchId)
    val n = Lake.read(spark, Config.Paths.bronzeKaggle).filter(col("batch_id") === batchId).count()
    println(s"[bronze] batch=$batchId lignes=$n colonnes=${raw.columns.length}")
    spark.stop()
  }
}
