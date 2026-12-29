package ma.emsi.iticket.batch

import ma.emsi.iticket.common._
import org.apache.spark.sql.functions._

/**
 * Chemin batch — étape 2 : Bronze Kaggle -> candidats Silver (nettoyés, typés, non encore admis).
 * Les doublons EXACTS sont supprimés ; les événements distincts d'un même incident sont conservés.
 * Great Expectations (Python) contrôle ensuite ces candidats avant leur admission.
 */
object SilverCandidatesBatch {
  def main(argv: Array[String]): Unit = {
    val a = Args.parse(argv)
    val spark = SparkSessionFactory.get("silver-candidates-batch")
    val batchId = a("batch-id")

    val bronze = Lake.read(spark, Config.Paths.bronzeKaggle).filter(col("batch_id") === batchId)
    val business = bronze.columns.filterNot(c => c.startsWith("_") || c == "batch_id" || c == "ingestion_ts")
    val noExactDup = bronze.dropDuplicates(business.toSeq)

    val candidates = Cleaning.kaggleToEvents(noExactDup, Cleaning.loadCategoryMapping(spark))
      .withColumn("batch_id", lit(batchId))
      .withColumn("ingestion_ts", current_timestamp())

    Lake.replaceBatch(candidates, Config.Paths.candidates, batchId)
    val n = Lake.read(spark, Config.Paths.candidates).filter(col("batch_id") === batchId).count()
    println(s"[silver-candidates] batch=$batchId bronze=${bronze.count()} sans_doublons_exacts=${noExactDup.count()} candidats=$n")
    spark.stop()
  }
}
