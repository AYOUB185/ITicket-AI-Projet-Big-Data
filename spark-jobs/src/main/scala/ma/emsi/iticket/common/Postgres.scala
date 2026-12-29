package ma.emsi.iticket.common

import java.sql.{Connection, DriverManager}
import java.util.Properties
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}

/** Publication des résultats vers PostgreSQL (lecture par Streamlit / Grafana). */
object Postgres {
  def props: Properties = {
    val p = new Properties()
    p.setProperty("user", Config.pgUser)
    p.setProperty("password", Config.pgPassword)
    p.setProperty("driver", "org.postgresql.Driver")
    p
  }

  def withConnection[T](f: Connection => T): T = {
    Class.forName("org.postgresql.Driver")
    val c = DriverManager.getConnection(Config.pgUrl, Config.pgUser, Config.pgPassword)
    try f(c) finally c.close()
  }

  def readTable(spark: SparkSession, table: String): DataFrame =
    spark.read.jdbc(Config.pgUrl, table, props)

  /**
   * Remplacement ATOMIQUE d'une table publiée : écriture dans `<t>__new`,
   * puis DROP + RENAME dans une seule transaction (les lecteurs ne voient jamais d'état partiel).
   */
  def publishAtomic(df: DataFrame, schemaTable: String): Unit = {
    val Array(schema, table) = schemaTable.split("\\.")
    val staging = s"$schema.${table}__new"
    df.write.mode(SaveMode.Overwrite).jdbc(Config.pgUrl, staging, props)
    withConnection { c =>
      c.setAutoCommit(false)
      val st = c.createStatement()
      try {
        st.execute(s"DROP TABLE IF EXISTS $schemaTable")
        st.execute(s"ALTER TABLE $staging RENAME TO $table")
        c.commit()
      } catch { case e: Throwable => c.rollback(); throw e }
      finally st.close()
    }
  }

  /** Upsert des prédictions (table NON publiée par Debezium => pas de boucle CDC). */
  def upsertPredictions(df: DataFrame): Unit = {
    df.select("ticket_id", "model_name", "model_version", "predicted_priority",
        "predicted_sla_risk", "confidence", "low_confidence", "source_row_version", "predicted_category")
      .foreachPartition { (rows: Iterator[org.apache.spark.sql.Row]) =>
        if (rows.nonEmpty) withConnection { c =>
          val ps = c.prepareStatement(
            """INSERT INTO ticket_predictions(ticket_id, model_name, model_version, predicted_priority,
              |  predicted_sla_risk, confidence, low_confidence, source_row_version, predicted_category, predicted_at)
              |VALUES (?,?,?,?,?,?,?,?,?, now())
              |ON CONFLICT (ticket_id, model_name) DO UPDATE SET
              |  model_version = EXCLUDED.model_version, predicted_priority = EXCLUDED.predicted_priority,
              |  predicted_sla_risk = EXCLUDED.predicted_sla_risk, confidence = EXCLUDED.confidence,
              |  low_confidence = EXCLUDED.low_confidence, source_row_version = EXCLUDED.source_row_version,
              |  predicted_category = EXCLUDED.predicted_category, predicted_at = now()
              |WHERE ticket_predictions.source_row_version IS NULL
              |   OR EXCLUDED.source_row_version >= ticket_predictions.source_row_version""".stripMargin)
          rows.foreach { r =>
            ps.setLong(1, r.getAs[String]("ticket_id").toLong)
            ps.setString(2, r.getAs[String]("model_name"))
            ps.setString(3, r.getAs[String]("model_version"))
            ps.setString(4, r.getAs[String]("predicted_priority"))
            val risk = r.getAs[Any]("predicted_sla_risk")
            if (risk == null) ps.setNull(5, java.sql.Types.DOUBLE) else ps.setDouble(5, risk.asInstanceOf[Double])
            ps.setDouble(6, r.getAs[Double]("confidence"))
            ps.setBoolean(7, r.getAs[Boolean]("low_confidence"))
            ps.setLong(8, r.getAs[Long]("source_row_version"))
            ps.setString(9, r.getAs[String]("predicted_category"))
            ps.addBatch()
          }
          ps.executeBatch(); ps.close()
        }
      }
  }

  /** Passe les tickets nouvellement classifiés au statut CLASSIFIE (sans toucher aux validations). */
  def markClassified(ids: Seq[Long]): Unit = if (ids.nonEmpty) withConnection { c =>
    val ps = c.prepareStatement(
      "UPDATE tickets SET status = 'CLASSIFIE' WHERE id = ANY (?) AND status IN ('CREE','EN_ATTENTE_CLASSIFICATION')")
    ps.setArray(1, c.createArrayOf("bigint", ids.map(Long.box).toArray[AnyRef]))
    ps.executeUpdate(); ps.close()
  }
}
