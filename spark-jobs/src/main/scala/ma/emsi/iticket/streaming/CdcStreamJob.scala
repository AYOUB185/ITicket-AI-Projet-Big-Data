package ma.emsi.iticket.streaming

import ma.emsi.iticket.common._
import ma.emsi.iticket.gold.GoldBuild
import ma.emsi.iticket.ml.{Champion, Inference}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQueryListener, Trigger}
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * Chemin « speed » de la Lambda — service continu, trois requêtes Structured Streaming :
 *
 *  Q1 kafka->bronze      : enveloppes Debezium BRUTES -> bronze/cdc_events (offsets, topic, horodatage)
 *  Q2 bronze->candidats  : nettoyage partagé (Cleaning) -> silver/_candidates (contrôlés par GX en Python)
 *                          + historique des interventions -> silver/interventions
 *  Q3 admis->silver/gold : lignes validées GX -> Silver (MERGE ordonné) -> prédiction (modèle champion)
 *                          -> ticket_predictions (PostgreSQL, table NON publiée) + Gold provisoire
 *
 * Fiabilité : checkpoints persistants, écritures idempotentes (replaceWhere par lot, MERGE sur clés stables),
 * événements tardifs gérés par l'ordre des versions (row_version) et non par l'heure d'arrivée.
 */
object CdcStreamJob {
  @volatile private var priority: Option[Champion] = None
  @volatile private var sla: Option[Champion] = None

  def main(argv: Array[String]): Unit = {
    val a = Args.parse(argv)
    val spark = SparkSessionFactory.get("cdc-stream")
    val trigger = Trigger.ProcessingTime(a.getOrElse("trigger", "10 seconds"))
    val cp = Config.Paths.checkpoints
    bootstrapTables(spark)
    spark.streams.addListener(new LoggingListener)

    // ------------------------------------------------------------------ Q1 Kafka -> Bronze
    val q1 = spark.readStream.format("kafka")
      .option("kafka.bootstrap.servers", Config.kafka)
      .option("subscribe", Config.kafkaTopics)
      .option("startingOffsets", "earliest")
      .option("failOnDataLoss", "false")
      .option("maxOffsetsPerTrigger", a.getOrElse("max-offsets", "5000"))
      .load()
      .select(col("key").cast("string").as("key"), col("value").cast("string").as("value"),
        col("topic"), col("partition"), col("offset"), col("timestamp").as("kafka_ts"),
        current_timestamp().as("ingestion_ts"), to_date(current_timestamp()).as("ingest_date"))
      .writeStream.queryName("q1_kafka_to_bronze").format(Config.lakeFormat)
      .option("checkpointLocation", s"$cp/q1_bronze").outputMode("append")
      .partitionBy("ingest_date").trigger(trigger)
      .start(Config.Paths.bronzeCdc)

    // ------------------------------------------------------------------ Q2 Bronze -> candidats
    val q2 = spark.readStream.format(Config.lakeFormat).load(Config.Paths.bronzeCdc)
      .writeStream.queryName("q2_bronze_to_candidates")
      .option("checkpointLocation", s"$cp/q2_candidates").trigger(trigger)
      .foreachBatch { (df: DataFrame, epoch: Long) => toCandidates(spark, df, epoch) }
      .start()

    // ------------------------------------------------------------------ Q3 Admis (GX) -> Silver/Gold
    val q3 = spark.readStream.format(Config.lakeFormat).load(Config.Paths.admittedStage)
      .filter(col("source") === Cleaning.Source_Streamlit)
      .writeStream.queryName("q3_admitted_to_silver_gold")
      .option("checkpointLocation", s"$cp/q3_silver_gold").trigger(trigger)
      .foreachBatch { (df: DataFrame, epoch: Long) => admitAndPredict(spark, df, epoch) }
      .start()

    println(s"[stream] démarré : ${Seq(q1, q2, q3).map(_.name).mkString(", ")}")
    spark.streams.awaitAnyTermination()
  }

  /** Crée les tables vides si absentes (un readStream exige une table existante). */
  def bootstrapTables(spark: SparkSession): Unit = {
    import spark.implicits._
    if (!Lake.exists(spark, Config.Paths.bronzeCdc)) {
      val empty = Seq.empty[(String, String, String, Int, Long, java.sql.Timestamp, java.sql.Timestamp, java.sql.Date)]
        .toDF("key", "value", "topic", "partition", "offset", "kafka_ts", "ingestion_ts", "ingest_date")
      Lake.overwrite(empty, Config.Paths.bronzeCdc, Seq("ingest_date"))
    }
    val emptyEvents = Cleaning.cdcTicketsToEvents(
      Seq.empty[String].toDF("value").withColumn("batch_id", lit("bootstrap"))
        .withColumn("ingestion_ts", current_timestamp()))
    if (!Lake.exists(spark, Config.Paths.candidates)) Lake.overwrite(emptyEvents, Config.Paths.candidates)
    if (!Lake.exists(spark, Config.Paths.admittedStage)) Lake.overwrite(emptyEvents, Config.Paths.admittedStage)
  }

  def toCandidates(spark: SparkSession, df: DataFrame, epoch: Long): Unit = {
    val batchId = s"cdc-$epoch"
    val bronze = df.withColumn("batch_id", lit(batchId)).withColumn("ingestion_ts", current_timestamp()).cache()
    val tickets = Cleaning.cdcTicketsToEvents(bronze.filter(col("topic").endsWith(".tickets")))
    // replaceWhere par lot : rejouer l'époque après une panne ne duplique rien
    Lake.replaceBatch(tickets, Config.Paths.candidates, batchId)
    val interv = Cleaning.cdcInterventions(bronze.filter(col("topic").endsWith(".ticket_events")))
    if (!interv.isEmpty)
      Lake.mergeLatest(spark, interv, Config.Paths.silverInterv, Seq("intervention_id"), Seq("is_deleted", "cdc_lsn"))
    bronze.unpersist()
  }

  def admitAndPredict(spark: SparkSession, df: DataFrame, epoch: Long): Unit = {
    if (df.isEmpty) return
    retry(3) {
      val events = SilverAdmission.admit(spark, df)
      val keys = events.select("source", "incident_id").distinct()
      val current = Lake.read(spark, Config.Paths.silverCurrent).join(keys, Seq("source", "incident_id")).cache()

      priority = Inference.refresh(spark, priority, "iticket-priority")
      sla = Inference.refresh(spark, sla, "iticket-sla-risk")
      val open = Inference.openStreamlitTickets(current)
      val preds = Inference.score(open, priority, sla).cache()
      if (!preds.isEmpty) {
        Lake.mergeLatest(spark, preds, Config.Paths.goldPredictions, Seq("ticket_id", "model_name"),
          Seq("source_row_version", "predicted_at"))
        Postgres.upsertPredictions(preds)
        val newIds = open.filter(col("status").isin("CREE", "EN_ATTENTE_CLASSIFICATION"))
          .select(col("incident_id").cast("long")).collect().map(_.getLong(0)).toSeq
        Postgres.markClassified(newIds)
      }
      // Gold provisoire : MERGE par clé métier (jamais de double comptage), remplacé par le recalcul batch
      val interv = if (Lake.exists(spark, Config.Paths.silverInterv)) Some(Lake.read(spark, Config.Paths.silverInterv)) else None
      val predTable = if (Lake.exists(spark, Config.Paths.goldPredictions))
        Some(Lake.read(spark, Config.Paths.goldPredictions)) else None
      val provisional = GoldBuild.fact(spark, current, predTable, interv)
      Lake.mergeLatest(spark, provisional, Config.Paths.goldFact, Seq("ticket_key"), Seq("event_version", "gold_updated_at"))
      // Suppressions : retirer du fait les tickets supprimés
      val deleted = current.filter(col("is_deleted")).select(sha2(concat_ws("|", col("source"), col("incident_id")), 256).as("ticket_key"))
      if (!deleted.isEmpty && Config.lakeFormat == "delta")
        io.delta.tables.DeltaTable.forPath(spark, Config.Paths.goldFact).as("t")
          .merge(deleted.as("d"), "t.ticket_key = d.ticket_key").whenMatched().delete().execute()
      println(s"[stream] epoch=$epoch événements=${events.count()} prédictions=${preds.count()}")
      current.unpersist(); preds.unpersist(); events.unpersist()
    }
  }

  /** Les MERGE concurrents (batch Gold vs streaming) peuvent entrer en conflit : on rejoue le micro-lot. */
  def retry[T](n: Int)(f: => T): T =
    try f catch {
      case e: Exception if n > 1 && e.getClass.getName.contains("Concurrent") =>
        System.err.println(s"[stream] conflit Delta (${e.getClass.getSimpleName}), nouvel essai"); Thread.sleep(2000)
        retry(n - 1)(f)
    }

  /** Journalise latence et débit de chaque micro-lot (également exposés à Prometheus par Spark). */
  class LoggingListener extends StreamingQueryListener {
    override def onQueryStarted(e: StreamingQueryListener.QueryStartedEvent): Unit =
      println(s"[stream] start ${e.name} id=${e.id}")
    override def onQueryProgress(e: StreamingQueryListener.QueryProgressEvent): Unit = {
      val p = e.progress
      println(f"[stream] ${p.name} batch=${p.batchId} rows=${p.numInputRows} " +
        f"in=${p.inputRowsPerSecond}%.1f/s proc=${p.processedRowsPerSecond}%.1f/s " +
        s"durée=${p.durationMs.get("triggerExecution")}ms")
    }
    override def onQueryTerminated(e: StreamingQueryListener.QueryTerminatedEvent): Unit =
      System.err.println(s"[stream] arrêt id=${e.id} erreur=${e.exception.getOrElse("aucune")}")
  }
}
