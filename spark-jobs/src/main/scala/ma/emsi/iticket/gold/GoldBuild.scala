package ma.emsi.iticket.gold

import ma.emsi.iticket.common._
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * Couche Gold : réconciliation batch + streaming, modèle en étoile, cube Spark SQL et KPI.
 *
 *  - Grain FACT_TICKETS = un ticket CONSOLIDÉ (clé métier source + incident_id), jamais un événement :
 *    un ticket présent dans les deux chemins n'est compté qu'une fois.
 *  - Recalcul batch complet sur l'état consolidé (silver/tickets_current), puis remplacement ATOMIQUE
 *    (overwrite Delta + swap PostgreSQL) des résultats provisoires écrits par le streaming.
 */
object GoldBuild {

  // ----------------------------------------------------------------------------- FAIT
  /** Construit des lignes de fait à partir de l'état courant (utilisé aussi par le streaming). */
  def fact(spark: SparkSession, current: DataFrame, predictions: Option[DataFrame],
           interventions: Option[DataFrame]): DataFrame = {
    val sla = typedLit(Cleaning.SlaMinutes)
    val pred = predictions.map(_.filter(col("model_name") === "iticket-priority" ||
        col("model_name") === "rule-impact-urgency")
      .select(col("ticket_id").as("incident_id"), col("predicted_priority"), col("model_version").as("pred_model_version"))
      .dropDuplicates("incident_id"))
    val takeCharge = interventions.map(_.filter(!col("is_deleted") &&
        col("event_type").isin("AFFECTATION", "STATUT"))
      .groupBy("incident_id").agg(min("created_at").as("take_charge_at")))

    var df = current.filter(!col("is_deleted"))
    df = pred.map(p => df.join(p, Seq("incident_id"), "left"))
      .getOrElse(df.withColumn("predicted_priority", lit(null).cast(StringType))
        .withColumn("pred_model_version", lit(null).cast(StringType)))
    // take_charge uniquement pour les tickets Streamlit (les ids Kaggle sont des "INC...")
    df = takeCharge.map(t => df.join(t.withColumn("source", lit(Cleaning.Source_Streamlit)),
        Seq("source", "incident_id"), "left"))
      .getOrElse(df.withColumn("take_charge_at", lit(null).cast(TimestampType)))

    val prioFinal = when(col("source") === Cleaning.Source_Kaggle, col("priority"))
      .otherwise(coalesce(col("priority_validated"), col("predicted_priority"), col("rule_priority")))
    val prioSource = when(col("source") === Cleaning.Source_Kaggle, lit("HISTORIQUE"))
      .when(col("priority_validated").isNotNull, lit("VALIDEE"))
      .when(col("predicted_priority").isNotNull, lit("PREDITE"))
      .otherwise(lit("REGLE"))
    val resMin = (unix_timestamp(col("resolved_at")) - unix_timestamp(col("opened_at"))) / 60.0
    val takeMin = (unix_timestamp(col("take_charge_at")) - unix_timestamp(col("opened_at"))) / 60.0
    val waitedMin = (unix_timestamp(current_timestamp()) - unix_timestamp(col("opened_at"))) / 60.0

    df.withColumn("priority_final", prioFinal)
      .withColumn("priority_source", prioSource)
      .withColumn("sla_target_minutes", element_at(sla, col("priority_final")))
      .withColumn("resolution_minutes",
        when(col("resolved_at").isNotNull && resMin >= 0 && col("anomaly_reasons").isNull, resMin))
      // SLA : historique ServiceNow (made_sla) pour Kaggle ; prise en charge vs objectif PROPOSÉ sinon
      .withColumn("sla_measurable", when(col("source") === Cleaning.Source_Kaggle, col("made_sla").isNotNull)
        .otherwise(col("sla_target_minutes").isNotNull &&
          (col("take_charge_at").isNotNull || waitedMin > col("sla_target_minutes"))))
      .withColumn("sla_met", when(col("source") === Cleaning.Source_Kaggle, col("made_sla"))
        .when(col("take_charge_at").isNotNull, takeMin <= col("sla_target_minutes"))
        .when(waitedMin > col("sla_target_minutes"), lit(false)))
      .withColumn("is_open", !coalesce(col("status").isin("RESOLU", "FERME"), lit(false)))
      .select(
        sha2(concat_ws("|", col("source"), col("incident_id")), 256).as("ticket_key"),
        col("source"), col("incident_id"),
        date_format(col("opened_at"), "yyyyMMdd").cast(IntegerType).as("opened_date_key"),
        date_format(col("resolved_at"), "yyyyMMdd").cast(IntegerType).as("resolved_date_key"),
        col("category"), col("category_raw"), col("subcategory_raw"),
        col("priority_final"), col("priority_source"), col("pred_model_version"),
        coalesce(col("resolved_by_pid"), col("assigned_to_pid")).as("technicien_pid"),
        coalesce(col("assignment_group"), lit("NON_AFFECTE")).as("team"),
        col("status"), col("opened_at"), col("resolved_at"), col("closed_at"), col("take_charge_at"),
        col("resolution_minutes"), col("sla_target_minutes"), col("sla_measurable"), col("sla_met"),
        coalesce(col("reopen_count"), lit(0)).as("reopen_count"), col("is_open"),
        col("is_simulated"), col("anomaly_reasons").isNotNull.as("has_anomaly"),
        col("event_version"), current_timestamp().as("gold_updated_at"))
  }

  // ----------------------------------------------------------------------------- DIMENSIONS
  def dimDate(spark: SparkSession, f: DataFrame): DataFrame = {
    val r = f.agg(min("opened_at"), max(greatest(col("opened_at"), coalesce(col("resolved_at"), col("opened_at")))))
      .head()
    val start = Option(r.getTimestamp(0)).map(_.toLocalDateTime.toLocalDate.toString).getOrElse("2016-01-01")
    spark.sql(s"SELECT explode(sequence(to_date('$start'), greatest(current_date(), " +
        s"to_date('${Option(r.getTimestamp(1)).map(_.toLocalDateTime.toLocalDate.toString).getOrElse(start)}')), " +
        "interval 1 day)) AS d")
      .select(date_format(col("d"), "yyyyMMdd").cast(IntegerType).as("date_key"), col("d").as("date"),
        dayofmonth(col("d")).as("jour"), month(col("d")).as("mois"), quarter(col("d")).as("trimestre"),
        year(col("d")).as("annee"), dayofweek(col("d")).as("jour_semaine"),
        date_format(col("d"), "yyyy-MM").as("annee_mois"))
  }

  def dimCategorie(f: DataFrame): DataFrame =
    f.select("category", "category_raw", "subcategory_raw").distinct()
      .withColumn("categorie_key", sha2(concat_ws("|", col("category"),
        coalesce(col("category_raw"), lit("")), coalesce(col("subcategory_raw"), lit(""))), 256))
      .withColumn("libelle", when(col("category") === Cleaning.NonMappe,
        lit("Non mappé (mapping à valider)")).otherwise(initcap(lower(regexp_replace(col("category"), "_", " ")))))

  def dimPriorite(spark: SparkSession): DataFrame = {
    import spark.implicits._
    Seq(("P1", "Critique", 15), ("P2", "Urgent", 60), ("P3", "Normal", 480), ("P4", "Faible", 2880))
      .toDF("priorite", "libelle", "sla_minutes_propose")
  }

  def dimStatut(spark: SparkSession): DataFrame = {
    import spark.implicits._
    Seq(("CREE", "Créé", true), ("EN_ATTENTE_CLASSIFICATION", "En attente de classification", true),
      ("CLASSIFIE", "Classifié", true), ("AFFECTE", "Affecté", true), ("EN_COURS", "En cours", true),
      ("RESOLU", "Résolu", false), ("FERME", "Fermé", false), ("REOUVERT", "Réouvert", true))
      .toDF("statut", "libelle", "est_ouvert")
  }

  def dimTechnicien(f: DataFrame): DataFrame =
    f.filter(col("technicien_pid").isNotNull).groupBy("technicien_pid")
      .agg(first("team", ignoreNulls = true).as("equipe"))

  // ----------------------------------------------------------------------------- CUBE & KPI
  def cube(spark: SparkSession): DataFrame = spark.sql(
    """SELECT d.annee_mois, f.category AS categorie, f.priority_final AS priorite, f.team AS equipe,
      |       GROUPING_ID(d.annee_mois, f.category, f.priority_final, f.team) AS niveau_agregation,
      |       COUNT(DISTINCT f.ticket_key) AS nb_tickets,
      |       SUM(CASE WHEN f.resolved_at IS NOT NULL THEN 1 ELSE 0 END) AS nb_resolus,
      |       ROUND(AVG(f.resolution_minutes), 1) AS temps_moyen_resolution_min,
      |       ROUND(SUM(CASE WHEN f.sla_measurable AND f.sla_met THEN 1 ELSE 0 END) /
      |             NULLIF(SUM(CASE WHEN f.sla_measurable THEN 1 ELSE 0 END), 0), 4) AS taux_respect_sla
      |FROM fact f JOIN dim_date d ON f.opened_date_key = d.date_key
      |WHERE NOT f.is_simulated
      |GROUP BY CUBE(d.annee_mois, f.category, f.priority_final, f.team)""".stripMargin)

  def rollupPeriode(spark: SparkSession): DataFrame = spark.sql(
    """SELECT d.annee, d.trimestre, d.mois, GROUPING_ID(d.annee, d.trimestre, d.mois) AS niveau_agregation,
      |       COUNT(DISTINCT f.ticket_key) AS nb_tickets, ROUND(AVG(f.resolution_minutes), 1) AS temps_moyen_resolution_min
      |FROM fact f JOIN dim_date d ON f.opened_date_key = d.date_key
      |WHERE NOT f.is_simulated
      |GROUP BY ROLLUP(d.annee, d.trimestre, d.mois)""".stripMargin)

  /** Volume, backlog (ouverts à la date), taux de résolution par cohorte, temps moyen, respect SLA. */
  def kpiDaily(f: DataFrame, dates: DataFrame): DataFrame = {
    val real = f.filter(!col("is_simulated"))
    val created = real.groupBy(col("opened_date_key").as("date_key")).agg(count(lit(1)).as("crees"))
    val resolved = real.filter(col("resolved_date_key").isNotNull)
      .groupBy(col("resolved_date_key").as("date_key"))
      .agg(count(lit(1)).as("resolus"), avg("resolution_minutes").as("temps_moyen_resolution_min"))
    // Sorties du backlog distinctes des resolutions horodatees.
    val exits = real
      .withColumn("end_backlog_at",
        when(
          col("status").isin("RESOLU", "FERME") &&
          col("resolved_at").isNotNull &&
          (col("resolved_at") >= col("opened_at")),
          col("resolved_at")
        ).when(
          col("status") === "FERME" &&
          col("closed_at").isNotNull &&
          (col("closed_at") >= col("opened_at")),
          col("closed_at")
        )
      )
      .filter(col("end_backlog_at").isNotNull)
      .groupBy(
        date_format(col("end_backlog_at"), "yyyyMMdd")
          .cast(IntegerType).as("date_key")
      )
      .agg(count(lit(1)).as("sorties_backlog"))

    val slaDay = real.filter(col("sla_measurable")).groupBy(col("opened_date_key").as("date_key"))
      .agg((sum(when(col("sla_met"), 1).otherwise(0)) / count(lit(1))).as("taux_respect_sla"))
    val cohort = real.withColumn("annee_mois", date_format(col("opened_at"), "yyyy-MM"))
      .groupBy("annee_mois")
      .agg((sum(when(col("resolved_at").isNotNull, 1).otherwise(0)) / count(lit(1))).as("taux_resolution_cohorte"))
    val w = Window.orderBy("date_key").rowsBetween(Window.unboundedPreceding, Window.currentRow)
    dates.select("date_key", "date", "annee_mois")
      .join(created, Seq("date_key"), "left").join(resolved, Seq("date_key"), "left")
      .join(exits, Seq("date_key"), "left").join(slaDay, Seq("date_key"), "left").join(cohort, Seq("annee_mois"), "left")
      .na.fill(0, Seq("crees", "resolus", "sorties_backlog"))
      .withColumn("backlog", sum("crees").over(w) - sum("sorties_backlog").over(w))
      .drop("sorties_backlog")
      .orderBy("date_key")
  }

  def kpiTechnicien(f: DataFrame): DataFrame =
    f.filter(!col("is_simulated") && col("technicien_pid").isNotNull)
      .groupBy("technicien_pid", "team")
      .agg(sum(when(col("is_open"), 1).otherwise(0)).as("tickets_ouverts"),
        sum(when(!col("is_open"), 1).otherwise(0)).as("tickets_resolus"),
        round(avg("resolution_minutes"), 1).as("temps_moyen_resolution_min"))

  /** Qualité ML : corrections / prédictions revues (données opérationnelles PostgreSQL). */
  def kpiMl(spark: SparkSession): Option[DataFrame] = scala.util.Try {
    val t = Postgres.readTable(spark, "(SELECT id, priority_validated, is_simulated FROM tickets) t")
    val p = Postgres.readTable(spark,
      "(SELECT ticket_id, model_name, model_version, predicted_priority, low_confidence FROM ticket_predictions " +
        "WHERE predicted_priority IS NOT NULL) p")
    p.join(t, p("ticket_id") === t("id")).filter(!col("is_simulated"))
      .groupBy("model_name", "model_version")
      .agg(count(lit(1)).as("predictions"),
        sum(when(col("priority_validated").isNotNull, 1).otherwise(0)).as("revues"),
        sum(when(col("priority_validated").isNotNull && col("priority_validated") =!= col("predicted_priority"), 1)
          .otherwise(0)).as("corrections"),
        sum(when(col("low_confidence"), 1).otherwise(0)).as("faible_confiance"))
      .withColumn("taux_correction", col("corrections") / when(col("revues") === 0, lit(null)).otherwise(col("revues")))
  }.toOption

  // ----------------------------------------------------------------------------- MAIN
  def main(argv: Array[String]): Unit = {
    val a = Args.parse(argv)
    val spark = SparkSessionFactory.get("gold-build")
    val publish = a.getOrElse("publish", "true") == "true"

    val current = Lake.read(spark, Config.Paths.silverCurrent)
    val preds = if (Lake.exists(spark, Config.Paths.goldPredictions)) Some(Lake.read(spark, Config.Paths.goldPredictions)) else None
    val interv = if (Lake.exists(spark, Config.Paths.silverInterv)) Some(Lake.read(spark, Config.Paths.silverInterv)) else None

    val f = fact(spark, current, preds, interv).cache()
    // Contrôle de réconciliation : une seule ligne par clé métier
    val dup = f.groupBy("ticket_key").count().filter(col("count") > 1).count()
    require(dup == 0, s"Réconciliation : $dup tickets en double dans le fait")

    Lake.overwrite(f, Config.Paths.goldFact)            // remplace atomiquement les lignes provisoires
    val factT = Lake.read(spark, Config.Paths.goldFact)
    val dd = dimDate(spark, factT)
    Lake.overwrite(dd, Config.Paths.goldDimDate)
    Lake.overwrite(dimCategorie(factT), Config.Paths.goldDimCat)
    Lake.overwrite(dimPriorite(spark), Config.Paths.goldDimPrio)
    Lake.overwrite(dimStatut(spark), Config.Paths.goldDimStatut)
    Lake.overwrite(dimTechnicien(factT), Config.Paths.goldDimTech)

    factT.createOrReplaceTempView("fact")
    Lake.read(spark, Config.Paths.goldDimDate).createOrReplaceTempView("dim_date")
    val cubeDf = cube(spark); val rollup = rollupPeriode(spark)
    val kd = kpiDaily(factT, Lake.read(spark, Config.Paths.goldDimDate))
    val kt = kpiTechnicien(factT)
    Lake.overwrite(cubeDf, Config.Paths.goldCube)
    Lake.overwrite(kd, Config.Paths.goldKpiDaily)
    Lake.overwrite(kt, Config.Paths.goldKpiTech)
    Lake.overwrite(rollup, s"${Config.lake}/gold/rollup_periode")

    if (publish) {
      Postgres.publishAtomic(Lake.read(spark, Config.Paths.goldCube), "gold.cube_tickets")
      Postgres.publishAtomic(Lake.read(spark, s"${Config.lake}/gold/rollup_periode"), "gold.rollup_periode")
      Postgres.publishAtomic(Lake.read(spark, Config.Paths.goldKpiDaily), "gold.kpi_daily")
      Postgres.publishAtomic(Lake.read(spark, Config.Paths.goldKpiTech), "gold.kpi_technicien")
      Postgres.publishAtomic(Lake.read(spark, Config.Paths.goldDimPrio), "gold.dim_priorite")
      Postgres.publishAtomic(factT.drop("technicien_pid").filter(!col("is_simulated"))
        .groupBy("source", "category", "priority_final", "status", "team")
        .agg(count(lit(1)).as("nb_tickets")), "gold.fact_tickets_summary")
      kpiMl(spark).foreach(df => Postgres.publishAtomic(df, "gold.kpi_ml"))
      Postgres.publishAtomic(spark.range(1).select(current_timestamp().as("gold_refreshed_at"),
        lit(factT.count()).as("nb_tickets")), "gold.refresh_status")
    }
    println(s"[gold] tickets consolidés=${factT.count()} lignes cube=${cubeDf.count()}")
    spark.stop()
  }
}
