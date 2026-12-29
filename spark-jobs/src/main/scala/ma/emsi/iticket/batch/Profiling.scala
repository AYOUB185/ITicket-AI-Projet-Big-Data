package ma.emsi.iticket.batch

import ma.emsi.iticket.common._
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * Profiling / EDA et rapport AVANT/APRÈS (valeurs réellement mesurées).
 * Sortie : table quality/profiling (batch_id, stage, column, metric, value) + JSON lisible.
 *
 *  --stage before : Bronze brut du lot (marqueurs "?" comptés comme inconnus)
 *  --stage after  : événements Silver admis du lot
 */
object Profiling {
  final case class Metric(batch_id: String, stage: String, column: String, metric: String,
                          value: Double, detail: String)

  def profile(df: DataFrame, batchId: String, stage: String, keyCols: Seq[String],
              technical: Set[String]): Seq[Metric] = {
    val cols = df.columns.filterNot(technical.contains)
    val total = df.count().toDouble
    val out = scala.collection.mutable.ArrayBuffer[Metric]()
    out += Metric(batchId, stage, "*", "rows", total, "")
    out += Metric(batchId, stage, "*", "exact_duplicates",
      total - df.select(cols.map(col): _*).distinct().count().toDouble, "")
    if (keyCols.forall(df.columns.contains)) {
      val dupKeys = df.groupBy(keyCols.map(col): _*).count().filter(col("count") > 1).count()
      out += Metric(batchId, stage, keyCols.mkString("+"), "duplicated_keys", dupKeys.toDouble, "")
    }

    // Nulls / inconnus et cardinalité, en un seul passage
    val aggs = cols.flatMap { c =>
      val isMissing = col(c).isNull || trim(col(c).cast(StringType)).isin(Cleaning.UnknownMarkers: _*)
      Seq(sum(when(isMissing, 1).otherwise(0)).as(s"${c}__nulls"),
          approx_count_distinct(col(c)).as(s"${c}__distinct"))
    }
    val row = df.agg(aggs.head, aggs.tail: _*).head()
    cols.foreach { c =>
      val nulls = Option(row.getAs[Any](s"${c}__nulls")).map(_.toString.toDouble).getOrElse(0d)
      out += Metric(batchId, stage, c, "null_or_unknown", nulls, "")
      out += Metric(batchId, stage, c, "null_rate", if (total == 0) 0 else nulls / total, "")
      out += Metric(batchId, stage, c, "distinct_approx",
        row.getAs[Long](s"${c}__distinct").toDouble, "")
    }

    // Distributions des colonnes de classe (top 15)
    Seq("priority", "impact", "urgency", "incident_state", "status", "category", "made_sla", "contact_type")
      .filter(df.columns.contains).foreach { c =>
        df.groupBy(col(c).cast(StringType).as("v")).count().orderBy(desc("count")).limit(15).collect()
          .foreach(r => out += Metric(batchId, stage, c, "class_count", r.getLong(1).toDouble,
            Option(r.getString(0)).getOrElse("<null>")))
      }

    // Plages de dates (après nettoyage uniquement : colonnes typées)
    df.schema.fields.filter(_.dataType == TimestampType).foreach { f =>
      val r = df.agg(min(col(f.name)), max(col(f.name))).head()
      out += Metric(batchId, stage, f.name, "date_range", 0, s"${r.get(0)} -> ${r.get(1)}")
    }
    if (stage == "after" && df.columns.contains("anomaly_reasons")) {
      df.filter(col("anomaly_reasons").isNotNull)
        .select(explode(split(col("anomaly_reasons"), ",")).as("a")).groupBy("a").count().collect()
        .foreach(r => out += Metric(batchId, stage, "anomaly_reasons", "anomaly_count",
          r.getLong(1).toDouble, r.getString(0)))
      // Erreurs de type : valeurs présentes en Bronze mais non convertibles (nulls introduits)
    }
    out.toSeq
  }

  def main(argv: Array[String]): Unit = {
    val a = Args.parse(argv)
    val spark = SparkSessionFactory.get("profiling")
    import spark.implicits._
    val batchId = a("batch-id"); val stage = a.getOrElse("stage", "before")

    val (df, keys) = stage match {
      case "before" =>
        (Lake.read(spark, Config.Paths.bronzeKaggle).filter($"batch_id" === batchId),
          Seq("number", "sys_mod_count", "sys_updated_at"))
      case "after" =>
        (Lake.read(spark, Config.Paths.silverEvents).filter($"batch_id" === batchId), Seq("event_key"))
      case s => throw new IllegalArgumentException(s"stage inconnu : $s")
    }
    val technical = Set("_source_file", "_file_sha256", "_row_id", "batch_id", "ingestion_ts",
      "admitted_ts", "_corrupt_record", "event_key")
    val metrics = profile(df, batchId, stage, keys, technical).toDF()
      .withColumn("computed_at", current_timestamp())

    if (stage == "after") {
      // Erreurs de type mesurées : valeur non vide en Bronze mais null après cast en Silver
      val bronze = Lake.read(spark, Config.Paths.bronzeKaggle).filter($"batch_id" === batchId)
      val checks = Seq("opened_at" -> "opened_at", "resolved_at" -> "resolved_at",
        "sys_updated_at" -> "event_ts", "impact" -> "impact", "urgency" -> "urgency", "priority" -> "priority")
      val bronzeNonEmpty = checks.map { case (b, _) =>
        sum(when(Cleaning.nullIfUnknown(col(b)).isNotNull, 1).otherwise(0)).as(b) }
      val silverNonNull = checks.map { case (_, s) => sum(when(col(s).isNotNull, 1).otherwise(0)).as(s) }
      val br = bronze.dropDuplicates().agg(bronzeNonEmpty.head, bronzeNonEmpty.tail: _*).head()
      val sr = df.agg(silverNonNull.head, silverNonNull.tail: _*).head()
      val typeErr = checks.map { case (b, s) =>
        Metric(batchId, "after", s, "type_errors_vs_bronze",
          math.max(0d, Option(br.getAs[Any](b)).map(_.toString.toDouble).getOrElse(0d) -
            Option(sr.getAs[Any](s)).map(_.toString.toDouble).getOrElse(0d)), s"source=$b")
      }.toDF().withColumn("computed_at", current_timestamp())
      write(metrics.unionByName(typeErr), batchId, stage)
    } else write(metrics, batchId, stage)
    spark.stop()
  }

  private def write(m: DataFrame, batchId: String, stage: String): Unit = {
    val withKey = m.withColumn("batch_id", concat(lit(batchId), lit("::"), lit(stage)))
    Lake.replaceBatch(withKey, Config.Paths.profiling, s"$batchId::$stage")
    m.coalesce(1).write.mode("overwrite").json(s"${Config.lake}/quality/reports/$batchId/$stage")
    m.filter(col("metric").isin("rows", "exact_duplicates", "duplicated_keys")).show(false)
  }
}
