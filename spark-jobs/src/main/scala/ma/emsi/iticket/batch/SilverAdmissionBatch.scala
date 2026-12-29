package ma.emsi.iticket.batch

import ma.emsi.iticket.common._
import org.apache.spark.sql.functions._

/**
 * Chemin batch — étape 4 : admission en Silver des lignes validées par GX pour un lot.
 * Refuse d'admettre un lot que GX n'a pas encore traité (contrôle de l'ordre du DAG).
 */
object SilverAdmissionBatch {
  def main(argv: Array[String]): Unit = {
    val a = Args.parse(argv)
    val spark = SparkSessionFactory.get("silver-admission-batch")
    val batchId = a("batch-id")

    require(Lake.exists(spark, Config.Paths.gxRuns) &&
      Lake.read(spark, Config.Paths.gxRuns).filter(col("batch_id") === batchId).count() > 0,
      s"Aucun run Great Expectations pour le lot $batchId : admission refusée")

    val admitted = Lake.read(spark, Config.Paths.admittedStage).filter(col("batch_id") === batchId)
    val events = SilverAdmission.admit(spark, admitted)
    println(s"[silver-admission] batch=$batchId admis=${events.count()}")
    spark.stop()
  }
}
