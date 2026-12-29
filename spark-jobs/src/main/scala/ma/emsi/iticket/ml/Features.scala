package ma.emsi.iticket.ml

import ma.emsi.iticket.common._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StringType
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * Variables CONNUES AU MOMENT DE L'OUVERTURE uniquement (pas de fuite de données) :
 * on prend le premier événement de chaque incident. Les cibles viennent du dernier événement.
 * Interdit en entrée : reassignment_count, reopen_count, sys_mod_count, made_sla, dates de résolution...
 */
object Features {
  val CategoricalCols: Seq[String] = Seq(
    "contact_type", "location", "category_raw", "subcategory_raw", "symptom",
    "assignment_group", "impact_s", "urgency_s", "knowledge_s", "priority_confirmation_s", "open_dow_s")
  val NumericCols: Seq[String] = Seq("open_hour")
  /**
   * Variables disponibles À LA FOIS dans l'historique Kaggle et dans les tickets Streamlit.
   * Le modèle SERVI aux techniciens est entraîné sur ce jeu : les variables propres à Kaggle
   * (location, symptom, sous-catégorie anonymisée...) n'existent pas pour les nouveaux tickets.
   */
  val CommonCategoricalCols: Seq[String] = Seq("contact_type", "impact_s", "urgency_s", "open_dow_s")
  def categoricalFor(featureSet: String): Seq[String] =
    if (featureSet == "full") CategoricalCols else CommonCategoricalCols
  val Missing = "__NA__"

  /** Colonnes d'entrée normalisées (communes entraînement / inférence batch / streaming). */
  def openingFeatures(firstEvents: DataFrame): DataFrame = {
    def s(c: String) = coalesce(col(c).cast(StringType), lit(Missing))
    firstEvents
      .withColumn("contact_type", s("contact_type"))
      .withColumn("location", s("location"))
      .withColumn("category_raw", s("category_raw"))
      .withColumn("subcategory_raw", s("subcategory_raw"))
      .withColumn("symptom", s("symptom"))
      .withColumn("assignment_group", s("assignment_group"))
      .withColumn("impact_s", s("impact"))
      .withColumn("urgency_s", s("urgency"))
      .withColumn("knowledge_s", s("knowledge"))
      .withColumn("priority_confirmation_s", s("priority_confirmation"))
      .withColumn("open_dow_s", coalesce(dayofweek(col("opened_at")).cast(StringType), lit(Missing)))
      .withColumn("open_hour", coalesce(hour(col("opened_at")), lit(12)).cast("double"))
  }

  /** Jeu d'apprentissage : une ligne par incident Kaggle (grain = incident). */
  def trainingSet(spark: SparkSession): DataFrame = {
    val ev = Lake.read(spark, Config.Paths.silverEvents)
      .filter(col("source") === Cleaning.Source_Kaggle && !col("is_deleted") && col("is_simulated") === false)
    val byInc = Window.partitionBy("incident_id")
    val first = ev.withColumn("_r", row_number().over(byInc.orderBy(
        col("event_version").asc_nulls_last, col("event_ts").asc_nulls_last))).filter(col("_r") === 1).drop("_r")
    val last = ev.withColumn("_r", row_number().over(byInc.orderBy(
        col("event_version").desc_nulls_last, col("event_ts").desc_nulls_last))).filter(col("_r") === 1)
      .select(col("incident_id"), col("made_sla").as("final_made_sla"), col("priority").as("final_priority"), col("event_ts").as("label_available_at"))

    val outCols = (Seq("incident_id", "source", "opened_at", "rule_priority", "label_priority", "label_sla_risk", "first_event_ts", "first_status", "first_delay_minutes", "label_available_at") ++
      CategoricalCols ++ NumericCols).map(col)
    val kaggle = openingFeatures(first).join(last, Seq("incident_id"))
      .withColumn("first_event_ts", col("event_ts"))
      .withColumn("first_status", col("status"))
      .withColumn("first_delay_minutes",
        (unix_timestamp(col("first_event_ts")) -
         unix_timestamp(col("opened_at"))) / 60.0)
      .withColumn("label_priority", col("priority"))
      // Risque SLA = 1 si l'objectif n'a PAS été atteint
      .withColumn("label_sla_risk", when(col("final_made_sla") === false, 1.0)
        .when(col("final_made_sla") === true, 0.0))
      .filter(col("opened_at").isNotNull)
      .select(outCols: _*)

    // Labels VALIDÉS par les techniciens (réentraînement) : priorité uniquement, jamais les prédictions
    val validated = if (!Lake.exists(spark, Config.Paths.silverCurrent)) None else Some(
      openingFeatures(Lake.read(spark, Config.Paths.silverCurrent)
        .filter(col("source") === Cleaning.Source_Streamlit && !col("is_deleted") && !col("is_simulated") &&
          col("priority_validated").isNotNull && col("opened_at").isNotNull))
        .withColumn("incident_id", concat(lit("APP-"), col("incident_id")))
        .withColumn("label_priority", col("priority_validated"))
        .withColumn("label_sla_risk", lit(null).cast("double"))
        .withColumn("first_event_ts", lit(null).cast("timestamp"))
        .withColumn("first_status", lit(null).cast("string"))
        .withColumn("first_delay_minutes", lit(null).cast("double"))
        .withColumn("label_available_at", lit(null).cast("timestamp"))
        .select(outCols: _*))
    validated.map(kaggle.unionByName(_)).getOrElse(kaggle)
  }

  def main(argv: Array[String]): Unit = {
    val spark = SparkSessionFactory.get("ml-features")
    val ts = trainingSet(spark)
    Lake.overwrite(ts, Config.Paths.goldFeatures)
    val r = Lake.read(spark, Config.Paths.goldFeatures)
    println(s"[features] incidents=${r.count()}")
    r.groupBy("label_priority").count().show()
    r.groupBy("label_sla_risk").count().show()
    spark.stop()
  }
}
