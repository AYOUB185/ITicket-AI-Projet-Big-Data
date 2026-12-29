package ma.emsi.iticket.common

import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{Column, DataFrame, SparkSession}

/**
 * Règles de nettoyage PARTAGÉES par le chemin batch (Kaggle) et le chemin streaming (CDC).
 * Une seule implémentation => pas de divergence de logique entre les deux branches de la Lambda.
 */
object Cleaning {

  // ------------------------------------------------------------------ Constantes métier
  val Source_Kaggle    = "KAGGLE"
  val Source_Streamlit = "STREAMLIT"
  val NonMappe         = "NON_MAPPE"
  val UnknownMarkers: Seq[String] = Seq("?", "", "null", "NULL", "None", "N/A", "n/a", "-")
  val Taxonomy: Seq[String] =
    Seq("MATERIEL", "LOGICIEL", "SYSTEME", "RESEAU", "SECURITE", "COMPTES_ACCES", "AUTRE")
  val SlaMinutes: Map[String, Int] = Map("P1" -> 15, "P2" -> 60, "P3" -> 480, "P4" -> 2880)

  /** Colonnes du modèle unifié d'événement (Silver). L'ordre est le contrat batch/stream. */
  val EventColumns: Seq[String] = Seq(
    "source", "incident_id", "event_key", "event_version", "event_ts",
    "state_raw", "status", "active", "reassignment_count", "reopen_count", "sys_mod_count", "made_sla",
    "caller_pid", "opened_by_pid", "assigned_to_pid", "resolved_by_pid",
    "opened_at", "resolved_at", "closed_at",
    "contact_type", "location", "category_raw", "subcategory_raw", "symptom",
    "category", "impact", "urgency", "priority", "rule_priority",
    "priority_validated", "category_validated",
    "assignment_group", "knowledge", "priority_confirmation", "closed_code",
    "title_clean", "description_clean", "declared_critical", "is_simulated", "is_deleted",
    "anomaly_reasons", "cdc_op", "cdc_lsn", "batch_id", "ingestion_ts")

  // ------------------------------------------------------------------ Primitives
  /** Marqueurs « inconnu » -> null (on n'invente aucune valeur). */
  def nullIfUnknown(c: Column): Column = {
    val t = trim(c)
    when(t.isNull || t.isin(UnknownMarkers: _*), lit(null).cast(StringType)).otherwise(t)
  }

  def toBool(c: Column): Column = {
    val l = lower(nullIfUnknown(c))
    when(l.isin("true", "t", "1", "yes", "oui"), true)
      .when(l.isin("false", "f", "0", "no", "non"), false)
      .otherwise(lit(null).cast(BooleanType))
  }

  def toInt(c: Column): Column = nullIfUnknown(c).cast(IntegerType)

  /** "2 - Medium" -> 2 ; valeurs hors 1..3 -> null. */
  def levelOf(c: Column): Column = {
    val n = regexp_extract(nullIfUnknown(c), "^\\s*(\\d+)", 1)
    val i = when(n === "", lit(null).cast(IntegerType)).otherwise(n.cast(IntegerType))
    when(i.between(1, 3), i).otherwise(lit(null).cast(IntegerType))
  }

  /** "1 - Critical" -> "P1" ; "P2" -> "P2" ; autre -> null. */
  def priorityOf(c: Column): Column = {
    val v = upper(nullIfUnknown(c))
    val n = regexp_extract(v, "^\\s*P?(\\d)", 1)
    when(n.isin("1", "2", "3", "4"), concat(lit("P"), n)).otherwise(lit(null).cast(StringType))
  }

  /** Règle métier impact × urgence (matrice ITIL 3x3 -> P1..P4), identique au trigger PostgreSQL. */
  def rulePriority(impact: Column, urgency: Column): Column = {
    val s = impact + urgency
    when(impact.isNull || urgency.isNull, lit(null).cast(StringType))
      .when(s === 2, "P1").when(s === 3, "P2").when(s === 4, "P3").otherwise("P4")
  }

  /** Dates Kaggle "29/2/2016 01:16" (UTC supposé, à confirmer avec la source). */
  def kaggleTs(c: Column): Column = {
    val v = nullIfUnknown(c)
    coalesce(to_timestamp(v, "d/M/yyyy H:mm"), to_timestamp(v, "d/M/yyyy H:mm:ss"))
  }

  /** Dates ISO-8601 émises par Debezium (ZonedTimestamp) -> timestamp UTC. */
  def isoTs(c: Column): Column = nullIfUnknown(c).cast(TimestampType)

  /** Pseudonymisation stable (HMAC simplifié : SHA-256 salé par un secret externalisé). */
  def pseudo(c: Column): Column = {
    val v = nullIfUnknown(c.cast(StringType))
    when(v.isNull, lit(null).cast(StringType))
      .otherwise(substring(sha2(concat(lit(Config.pseudoSecret), lit(":"), v), 256), 1, 16))
  }

  /** Nettoyage + anonymisation du texte libre (HTML, espaces, emails, téléphones, IP). */
  def cleanText(c: Column): Column = {
    var t: Column = nullIfUnknown(c)
    t = regexp_replace(t, "(?i)<br\\s*/?>|</p>", " ")
    t = regexp_replace(t, "<[^>]+>", " ")
    t = regexp_replace(t, "&nbsp;|&#160;", " ")
    t = regexp_replace(t, "&amp;", "&")
    t = regexp_replace(t, "&lt;|&gt;|&quot;|&#39;", " ")
    t = regexp_replace(t, "[\\w.+-]+@[\\w-]+\\.[\\w.-]+", " [EMAIL] ")
    t = regexp_replace(t, "\\b(?:\\d{1,3}\\.){3}\\d{1,3}\\b", " [IP] ")
    t = regexp_replace(t, "(?<!\\w)\\+?\\d[\\d .-]{7,}\\d(?!\\w)", " [TEL] ")
    t = regexp_replace(t, "(?i)(password|mot de passe|mdp|pwd)\\s*[:=]\\s*\\S+", "$1: [SECRET]")
    t = regexp_replace(t, "\\s+", " ")
    lower(trim(t))
  }

  /** Statuts Kaggle (ServiceNow) -> cycle de vie ITicket. */
  def kaggleStatus(c: Column): Column = {
    val v = lower(nullIfUnknown(c))
    when(v === "new", "CREE")
      .when(v === "active", "EN_COURS")
      .when(v.startsWith("awaiting"), "EN_COURS")
      .when(v === "resolved", "RESOLU")
      .when(v === "closed", "FERME")
      .otherwise(lit(null).cast(StringType))
  }

  /** Raisons d'anomalie : isolées et tracées, jamais supprimées arbitrairement. */
  def anomalyReasons(df: DataFrame): Column = {
    val checks: Seq[(Column, String)] = Seq(
      (col("opened_at").isNull, "DATE_OUVERTURE_MANQUANTE"),
      (col("resolved_at") < col("opened_at"), "RESOLUTION_AVANT_OUVERTURE"),
      (col("closed_at") < col("opened_at"), "CLOTURE_AVANT_OUVERTURE"),
      ((unix_timestamp(col("resolved_at")) - unix_timestamp(col("opened_at"))) > 365L * 86400L,
        "DUREE_EXCESSIVE"),
      (col("event_ts") > (current_timestamp() + expr("INTERVAL 1 DAY")), "DATE_FUTURE"),
      (col("reassignment_count") < 0 || col("reopen_count") < 0 || col("sys_mod_count") < 0,
        "COMPTEUR_NEGATIF"),
      (col("state_raw").isNotNull && col("status").isNull, "ETAT_INCONNU"),
      (col("rule_priority").isNotNull && col("priority").isNotNull &&
        col("rule_priority") =!= col("priority") && col("source") === Source_Kaggle,
        "PRIORITE_INCOHERENTE_REGLE")
    )
    val flags = checks.map { case (cond, label) => when(coalesce(cond, lit(false)), lit(label)) }
    val joined = concat_ws(",", flags: _*)
    when(joined === "", lit(null).cast(StringType)).otherwise(joined)
  }

  /** Mapping catégories historiques -> taxonomie : uniquement les lignes VALIDÉES du référentiel. */
  def loadCategoryMapping(spark: SparkSession): DataFrame = {
    val path = s"${Config.referenceDir}/category_mapping.csv"
    val schema = StructType(Seq(
      StructField("category_raw", StringType), StructField("category_target", StringType),
      StructField("validated", StringType), StructField("validated_by", StringType)))
    val fs = new org.apache.hadoop.fs.Path(path).getFileSystem(spark.sparkContext.hadoopConfiguration)
    if (!fs.exists(new org.apache.hadoop.fs.Path(path)))
      spark.createDataFrame(spark.sparkContext.emptyRDD[org.apache.spark.sql.Row], schema)
        .select("category_raw", "category_target")
    else
      spark.read.option("header", "true").option("comment", "#").schema(schema).csv(path)
        .filter(lower(trim(col("validated"))) === "true" && upper(col("category_target")).isin(Taxonomy: _*))
        .select(trim(col("category_raw")).as("category_raw"), upper(trim(col("category_target"))).as("category_target"))
        .dropDuplicates("category_raw")
  }

  private def finalize(df: DataFrame): DataFrame = {
    val withAnom = df.withColumn("anomaly_reasons", anomalyReasons(df))
    withAnom.select(EventColumns.map(col): _*)
  }

  // ------------------------------------------------------------------ Batch : Kaggle -> modèle unifié
  /**
   * @param raw lignes Bronze Kaggle (toutes les colonnes en String) + batch_id, ingestion_ts
   */
  def kaggleToEvents(raw: DataFrame, mapping: DataFrame): DataFrame = {
    val base = raw
      .withColumn("source", lit(Source_Kaggle))
      .withColumn("incident_id", nullIfUnknown(col("number")))
      .withColumn("event_ts", kaggleTs(col("sys_updated_at")))
      .withColumn("sys_mod_count", toInt(col("sys_mod_count")))
      .withColumn("event_version", col("sys_mod_count").cast(LongType))
      .withColumn("event_key", sha2(concat_ws("|", lit(Source_Kaggle), col("incident_id"),
        coalesce(col("sys_mod_count").cast(StringType), lit("")),
        coalesce(nullIfUnknown(col("sys_updated_at")), lit("")),
        coalesce(nullIfUnknown(col("incident_state")), lit(""))), 256))
      .withColumn("state_raw", nullIfUnknown(col("incident_state")))
      .withColumn("status", kaggleStatus(col("incident_state")))
      .withColumn("active", toBool(col("active")))
      .withColumn("reassignment_count", toInt(col("reassignment_count")))
      .withColumn("reopen_count", toInt(col("reopen_count")))
      .withColumn("made_sla", toBool(col("made_sla")))
      .withColumn("caller_pid", pseudo(col("caller_id")))
      .withColumn("opened_by_pid", pseudo(col("opened_by")))
      .withColumn("assigned_to_pid", pseudo(col("assigned_to")))
      .withColumn("resolved_by_pid", pseudo(col("resolved_by")))
      .withColumn("opened_at", kaggleTs(col("opened_at")))
      .withColumn("resolved_at", kaggleTs(col("resolved_at")))
      .withColumn("closed_at", kaggleTs(col("closed_at")))
      .withColumn("contact_type", nullIfUnknown(col("contact_type")))
      .withColumn("location", nullIfUnknown(col("location")))
      .withColumn("category_raw", nullIfUnknown(col("category")))
      .withColumn("subcategory_raw", nullIfUnknown(col("subcategory")))
      .withColumn("symptom", nullIfUnknown(col("u_symptom")))
      .withColumn("impact", levelOf(col("impact")))
      .withColumn("urgency", levelOf(col("urgency")))
      .withColumn("priority", priorityOf(col("priority")))
      .withColumn("rule_priority", rulePriority(col("impact"), col("urgency")))
      .withColumn("priority_validated", lit(null).cast(StringType))
      .withColumn("category_validated", lit(null).cast(StringType))
      .withColumn("assignment_group", nullIfUnknown(col("assignment_group")))
      .withColumn("knowledge", toBool(col("knowledge")))
      .withColumn("priority_confirmation", toBool(col("u_priority_confirmation")))
      .withColumn("closed_code", nullIfUnknown(col("closed_code")))
      .withColumn("title_clean", lit(null).cast(StringType))
      .withColumn("description_clean", lit(null).cast(StringType))
      .withColumn("declared_critical", lit(false))
      .withColumn("is_simulated", lit(false))
      .withColumn("is_deleted", lit(false))
      .withColumn("cdc_op", lit(null).cast(StringType))
      .withColumn("cdc_lsn", lit(null).cast(LongType))

    val mapped = base.join(broadcast(mapping), Seq("category_raw"), "left")
      .withColumn("category", coalesce(col("category_target"), lit(NonMappe)))
    finalize(mapped)
  }

  // ------------------------------------------------------------------ Streaming : CDC -> modèle unifié
  /** Schéma de l'image d'une ligne `public.tickets` dans l'enveloppe Debezium. */
  val TicketRowSchema: StructType = StructType(Seq(
    StructField("id", LongType), StructField("client_id", LongType),
    StructField("title", StringType), StructField("description", StringType),
    StructField("declared_category", StringType),
    StructField("impact", IntegerType), StructField("urgency", IntegerType),
    StructField("declared_critical", BooleanType), StructField("rule_priority", StringType),
    StructField("status", StringType),
    StructField("category_validated", StringType), StructField("priority_validated", StringType),
    StructField("validated_by", LongType), StructField("validated_at", StringType),
    StructField("assigned_to", LongType), StructField("assignment_group", StringType),
    StructField("resolution_note", StringType), StructField("reopen_count", IntegerType),
    StructField("created_at", StringType), StructField("updated_at", StringType),
    StructField("resolved_at", StringType), StructField("closed_at", StringType),
    StructField("row_version", LongType), StructField("is_simulated", BooleanType)))

  val InterventionRowSchema: StructType = StructType(Seq(
    StructField("id", LongType), StructField("ticket_id", LongType), StructField("actor_id", LongType),
    StructField("event_type", StringType), StructField("old_value", StringType),
    StructField("new_value", StringType), StructField("comment", StringType),
    StructField("created_at", StringType)))

  def envelopeSchema(row: StructType): StructType = StructType(Seq(
    StructField("before", row), StructField("after", row), StructField("op", StringType),
    StructField("ts_ms", LongType),
    StructField("source", StructType(Seq(
      StructField("table", StringType), StructField("lsn", LongType),
      StructField("ts_ms", LongType), StructField("snapshot", StringType))))))

  /**
   * @param bronze lignes Bronze CDC (value JSON brut, topic, offset...) filtrées sur la table tickets,
   *               avec batch_id et ingestion_ts.
   */
  def cdcTicketsToEvents(bronze: DataFrame): DataFrame = {
    val env = bronze.withColumn("e", from_json(col("value"), envelopeSchema(TicketRowSchema)))
    val isDel = col("e.op") === "d"
    val r = (name: String) => when(isDel, col(s"e.before.$name")).otherwise(col(s"e.after.$name"))

    val base = env
      .filter(col("e").isNotNull && col("e.op").isin("c", "u", "d", "r"))
      .withColumn("source", lit(Source_Streamlit))
      .withColumn("incident_id", r("id").cast(StringType))
      .withColumn("is_deleted", isDel)
      .withColumn("event_version", r("row_version"))
      .withColumn("event_key", sha2(concat_ws("|", lit(Source_Streamlit), col("incident_id"),
        coalesce(col("event_version").cast(StringType), lit("")), col("is_deleted").cast(StringType)), 256))
      .withColumn("event_ts", coalesce(isoTs(r("updated_at")), (col("e.ts_ms") / 1000).cast(TimestampType)))
      .withColumn("state_raw", r("status"))
      .withColumn("status", when(r("status").isin("CREE", "EN_ATTENTE_CLASSIFICATION", "CLASSIFIE",
        "AFFECTE", "EN_COURS", "RESOLU", "FERME", "REOUVERT"), r("status")))
      .withColumn("active", !r("status").isin("RESOLU", "FERME"))
      .withColumn("reassignment_count", lit(null).cast(IntegerType))
      .withColumn("reopen_count", r("reopen_count"))
      .withColumn("sys_mod_count", r("row_version").cast(IntegerType))
      .withColumn("made_sla", lit(null).cast(BooleanType)) // calculé en Gold à partir des SLA proposés
      .withColumn("caller_pid", pseudo(r("client_id")))
      .withColumn("opened_by_pid", pseudo(r("client_id")))
      .withColumn("assigned_to_pid", pseudo(r("assigned_to")))
      .withColumn("resolved_by_pid", when(r("status").isin("RESOLU", "FERME"), pseudo(r("assigned_to"))))
      .withColumn("opened_at", isoTs(r("created_at")))
      .withColumn("resolved_at", isoTs(r("resolved_at")))
      .withColumn("closed_at", isoTs(r("closed_at")))
      .withColumn("contact_type", lit("Self service"))
      .withColumn("location", lit(null).cast(StringType))
      .withColumn("category_raw", r("declared_category"))
      .withColumn("subcategory_raw", lit(null).cast(StringType))
      .withColumn("symptom", lit(null).cast(StringType))
      .withColumn("category_validated", r("category_validated"))
      .withColumn("category", coalesce(r("category_validated"), r("declared_category"), lit(NonMappe)))
      .withColumn("impact", when(r("impact").between(1, 3), r("impact")))
      .withColumn("urgency", when(r("urgency").between(1, 3), r("urgency")))
      .withColumn("rule_priority", rulePriority(col("impact"), col("urgency")))
      .withColumn("declared_critical", coalesce(r("declared_critical"), lit(false)))
      .withColumn("rule_priority", when(col("declared_critical"), lit("P1")).otherwise(col("rule_priority")))
      .withColumn("priority_validated", r("priority_validated"))
      // Les corrections manuelles restent prioritaires sur les prédictions et la règle
      .withColumn("priority", coalesce(r("priority_validated"), col("rule_priority")))
      .withColumn("assignment_group", r("assignment_group"))
      .withColumn("knowledge", lit(null).cast(BooleanType))
      .withColumn("priority_confirmation", r("priority_validated").isNotNull)
      .withColumn("closed_code", lit(null).cast(StringType))
      .withColumn("title_clean", cleanText(r("title")))
      .withColumn("description_clean", cleanText(r("description")))
      .withColumn("is_simulated", coalesce(r("is_simulated"), lit(false)))
      .withColumn("cdc_op", col("e.op"))
      .withColumn("cdc_lsn", col("e.source.lsn"))
    finalize(base)
  }

  def cdcInterventions(bronze: DataFrame): DataFrame = {
    val env = bronze.withColumn("e", from_json(col("value"), envelopeSchema(InterventionRowSchema)))
    val isDel = col("e.op") === "d"
    val r = (name: String) => when(isDel, col(s"e.before.$name")).otherwise(col(s"e.after.$name"))
    env.filter(col("e").isNotNull && r("id").isNotNull && r("ticket_id").isNotNull)
      .select(
        r("id").as("intervention_id"),
        r("ticket_id").cast(StringType).as("incident_id"),
        pseudo(r("actor_id")).as("actor_pid"),
        upper(r("event_type")).as("event_type"),
        r("old_value").as("old_value"), r("new_value").as("new_value"),
        cleanText(r("comment")).as("comment_clean"),
        isoTs(r("created_at")).as("created_at"),
        isDel.as("is_deleted"), col("e.source.lsn").as("cdc_lsn"),
        col("batch_id"), col("ingestion_ts"))
  }
}
