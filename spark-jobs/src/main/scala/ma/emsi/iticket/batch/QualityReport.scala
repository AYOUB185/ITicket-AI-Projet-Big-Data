package ma.emsi.iticket.batch

import ma.emsi.iticket.common._
import org.apache.spark.sql.functions._

/**
 * Rapport qualité AVANT / APRÈS d'un lot : lignes, doublons exacts, taux de nulls par colonne,
 * erreurs de type, incohérences (anomalies), rejets GX et taux de conformité.
 * Publié dans gold/quality_report et PostgreSQL gold.quality_report (dashboard).
 */
object QualityReport {
  def main(argv: Array[String]): Unit = {
    val a = Args.parse(argv)
    val spark = SparkSessionFactory.get("quality-report")
    val batchId = a("batch-id")

    val prof = Lake.read(spark, Config.Paths.profiling)
      .filter(col("batch_id").isin(s"$batchId::before", s"$batchId::after"))
      .withColumn("batch_id", lit(batchId))

    val gx = Lake.read(spark, Config.Paths.gxRuns).filter(col("batch_id") === batchId)
      .orderBy(desc("run_ts")).limit(1)
      .select(lit(batchId).as("batch_id"), lit("gx").as("stage"), lit("*").as("column"),
        explode(map(
          lit("evaluated_rows"), col("evaluated_rows").cast("double"),
          lit("rejected_rows"), col("rejected_rows").cast("double"),
          lit("admitted_rows"), col("admitted_rows").cast("double"),
          lit("conformity_rate"), col("conformity_rate"),
          lit("expectations_failed"), col("expectations_failed").cast("double"))).as(Seq("metric", "value")),
        lit("").as("detail"), current_timestamp().as("computed_at"))

    val report = prof.select("batch_id", "stage", "column", "metric", "value", "detail", "computed_at")
      .unionByName(gx)

    Lake.replaceBatch(report, Config.Paths.qualityReport, batchId)
    if (a.getOrElse("publish", "true") == "true")
      Postgres.publishAtomic(Lake.read(spark, Config.Paths.qualityReport), "gold.quality_report")
    report.filter(col("column") === "*").orderBy("stage", "metric").show(50, false)
    spark.stop()
  }
}
