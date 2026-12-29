package ma.emsi.iticket.common

import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * Admission en Silver des lignes VALIDÉES par Great Expectations (commune batch + streaming).
 *  1. silver/ticket_events : historique complet, insertion idempotente sur event_key ;
 *  2. silver/tickets_current : état courant par clé métier (source, incident_id),
 *     MERGE ordonné par (event_version, event_ts, is_deleted).
 */
object SilverAdmission {
  val BusinessKey: Seq[String] = Seq("source", "incident_id")
  val VersionCols: Seq[String] = Seq("event_version", "event_ts", "is_deleted")

  def admit(spark: SparkSession, admitted: DataFrame): DataFrame = {
    val events = admitted.select(Cleaning.EventColumns.map(col): _*)
      .withColumn("admitted_ts", current_timestamp())
      .persist()
    Lake.insertNew(spark, events, Config.Paths.silverEvents, Seq("event_key"))
    Lake.mergeLatest(spark, events, Config.Paths.silverCurrent, BusinessKey, VersionCols)
    events
  }
}
