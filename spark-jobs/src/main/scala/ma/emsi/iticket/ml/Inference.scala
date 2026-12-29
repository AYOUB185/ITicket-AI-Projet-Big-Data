package ma.emsi.iticket.ml

import java.util.Properties

import ma.emsi.iticket.common._
import org.apache.hadoop.fs.Path
import org.apache.spark.ml.PipelineModel
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StringType
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * Modèle « champion » promu par l'étape MLflow (mlops/track_and_promote.py), qui écrit :
 *   models/<nom>/champion/model             (PipelineModel)
 *   models/<nom>/champion/champion.properties (version, seuil, labels...)
 */
final case class Champion(name: String, version: String, threshold: Double, ruleDetermined: Boolean,
                          positiveIndex: Int, model: PipelineModel, loadedAtMtime: Long)

object Inference {
  private def propsPath(name: String) = s"${Config.Paths.models}/$name/champion/champion.properties"

  def championMtime(spark: SparkSession, name: String): Long = {
    val p = new Path(propsPath(name))
    val fs = p.getFileSystem(spark.sparkContext.hadoopConfiguration)
    if (fs.exists(p)) fs.getFileStatus(p).getModificationTime else -1L
  }

  def loadChampion(spark: SparkSession, name: String): Option[Champion] = {
    val mtime = championMtime(spark, name)
    if (mtime < 0) return None
    val p = new Path(propsPath(name))
    val fs = p.getFileSystem(spark.sparkContext.hadoopConfiguration)
    val props = new Properties()
    val in = fs.open(p)
    try props.load(in) finally in.close()
    val model = PipelineModel.load(s"${Config.Paths.models}/$name/champion/model")
    Some(Champion(name, props.getProperty("version", "?"),
      props.getProperty("confidence_threshold", "0.5").toDouble,
      props.getProperty("rule_determined", "false").toBoolean,
      props.getProperty("positive_index", "-1").toInt, model, mtime))
  }

  /** Recharge le champion si une nouvelle version a été promue (appelé à chaque micro-lot). */
  def refresh(spark: SparkSession, current: Option[Champion], name: String): Option[Champion] = {
    val m = championMtime(spark, name)
    if (current.exists(_.loadedAtMtime == m)) current else loadChampion(spark, name)
  }

  /**
   * @param current lignes de silver/tickets_current (modèle unifié) à scorer
   * @return une ligne par (ticket, modèle) au format de la table ticket_predictions
   */
  def score(current: DataFrame, priority: Option[Champion], sla: Option[Champion]): DataFrame = {
    val feats = Features.openingFeatures(current)
      .withColumn("ticket_id", col("incident_id"))
      .withColumn("source_row_version", col("event_version"))
    val parts = scala.collection.mutable.ArrayBuffer[DataFrame]()

    priority match {
      // Si la priorité est entièrement déterminée par la règle, on applique la règle métier
      case Some(c) if c.ruleDetermined =>
        parts += feats.select(col("ticket_id"), lit(c.name).as("model_name"),
          lit(s"${c.version}+rule").as("model_version"), col("rule_priority").as("predicted_priority"),
          lit(null).cast("double").as("predicted_sla_risk"), lit(1.0).as("confidence"),
          lit(false).as("low_confidence"), col("source_row_version"))
      case Some(c) =>
        val s = c.model.transform(feats).withColumn("confidence", array_max(vector_to_array(col("probability"))))
        parts += s.select(col("ticket_id"), lit(c.name).as("model_name"), lit(c.version).as("model_version"),
          col("pred_label").as("predicted_priority"), lit(null).cast("double").as("predicted_sla_risk"),
          col("confidence"), (col("confidence") < c.threshold).as("low_confidence"), col("source_row_version"))
      case None =>
        parts += feats.select(col("ticket_id"), lit("rule-impact-urgency").as("model_name"),
          lit("rule").as("model_version"), col("rule_priority").as("predicted_priority"),
          lit(null).cast("double").as("predicted_sla_risk"), lit(1.0).as("confidence"),
          lit(false).as("low_confidence"), col("source_row_version"))
    }
    sla.foreach { c =>
      val s = c.model.transform(feats).withColumn("_p", vector_to_array(col("probability")))
      parts += s.select(col("ticket_id"), lit(c.name).as("model_name"), lit(c.version).as("model_version"),
        lit(null).cast(StringType).as("predicted_priority"),
        element_at(col("_p"), c.positiveIndex + 1).as("predicted_sla_risk"),
        array_max(col("_p")).as("confidence"),
        (array_max(col("_p")) < c.threshold).as("low_confidence"), col("source_row_version"))
    }
    // Catégorie proposée par mots-clés (titre + description nettoyés) — tickets de l'application uniquement
    val cat = feats.withColumn("_c", CategoryRules.propose(concat_ws(" ", col("title_clean"), col("description_clean"))))
      .filter(col("_c").isNotNull)
    parts += cat.select(col("ticket_id"), lit(CategoryRules.ModelName).as("model_name"),
      lit(CategoryRules.Version).as("model_version"), lit(null).cast(StringType).as("predicted_priority"),
      lit(null).cast("double").as("predicted_sla_risk"), col("_c.confidence").as("confidence"),
      col("_c.low_confidence").as("low_confidence"), col("source_row_version"),
      col("_c.category").as("predicted_category"))

    parts.map(p => if (p.columns.contains("predicted_category")) p
                   else p.withColumn("predicted_category", lit(null).cast(StringType)))
      .reduce(_ unionByName _).withColumn("predicted_at", current_timestamp())
  }

  /** Tickets opérationnels à scorer : source Streamlit, non supprimés, non fermés. */
  def openStreamlitTickets(current: DataFrame): DataFrame =
    current.filter(col("source") === Cleaning.Source_Streamlit && !col("is_deleted") &&
      !col("status").isin("FERME"))
}

/** Recalcul batch des prédictions (après promotion d'un nouveau modèle). */
object BatchInference {
  def main(argv: Array[String]): Unit = {
    val spark = SparkSessionFactory.get("batch-inference")
    if (!Lake.exists(spark, Config.Paths.silverCurrent)) { println("[inference] Silver vide"); spark.stop(); return }
    val cur = Inference.openStreamlitTickets(Lake.read(spark, Config.Paths.silverCurrent))
    val pri = Inference.loadChampion(spark, "iticket-priority")
    val sla = Inference.loadChampion(spark, "iticket-sla-risk")
    val preds = Inference.score(cur, pri, sla).cache()
    if (preds.count() > 0) {
      Lake.mergeLatest(spark, preds, Config.Paths.goldPredictions, Seq("ticket_id", "model_name"),
        Seq("source_row_version", "predicted_at"))
      Postgres.upsertPredictions(preds)
    }
    println(s"[inference] prédictions=${preds.count()} priorité=${pri.map(_.version)} sla=${sla.map(_.version)}")
    spark.stop()
  }
}
