package ma.emsi.iticket

import ma.emsi.iticket.common.Cleaning
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class CleaningSpec extends AnyFunSuite with BeforeAndAfterAll {
  lazy val spark: SparkSession = SparkSession.builder().master("local[1]").appName("test")
    .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false").getOrCreate()
  import spark.implicits._

  override def afterAll(): Unit = spark.stop()

  test("marqueurs inconnus -> null, niveaux et priorités normalisés") {
    val r = Seq(("?", "2 - Medium", "1 - Critical"), ("", "4 - Bad", "P3"), (" x ", "?", "?"))
      .toDF("a", "lvl", "p")
      .select(Cleaning.nullIfUnknown($"a"), Cleaning.levelOf($"lvl"), Cleaning.priorityOf($"p")).collect()
    assert(r(0).isNullAt(0) && r(0).getInt(1) == 2 && r(0).getString(2) == "P1")
    assert(r(1).isNullAt(0) && r(1).isNullAt(1) && r(1).getString(2) == "P3")
    assert(r(2).getString(0) == "x" && r(2).isNullAt(1) && r(2).isNullAt(2))
  }

  test("règle impact x urgence identique au trigger PostgreSQL") {
    val r = Seq((1, 1), (1, 2), (2, 2), (3, 1), (2, 3), (3, 3)).toDF("i", "u")
      .select(Cleaning.rulePriority($"i", $"u")).as[String].collect().toSeq
    assert(r == Seq("P1", "P2", "P3", "P3", "P4", "P4"))
  }

  test("anonymisation du texte libre") {
    val t = Seq("<p>Contact: jean.dupont@acme.ma tel +212 6 12 34 56 78 IP 10.0.0.12 mdp: Secret123</p>")
      .toDF("t").select(Cleaning.cleanText($"t")).as[String].head()
    assert(!t.contains("jean.dupont") && t.contains("[email]") && t.contains("[ip]") && t.contains("[tel]"))
    assert(!t.contains("secret123") && !t.contains("<p>"))
  }

  test("Kaggle -> modèle unifié : dates, pseudonymisation, catégorie non mappée") {
    val cols = Seq("number", "incident_state", "active", "reassignment_count", "reopen_count", "sys_mod_count",
      "made_sla", "caller_id", "opened_by", "opened_at", "sys_created_by", "sys_created_at", "sys_updated_by",
      "sys_updated_at", "contact_type", "location", "category", "subcategory", "u_symptom", "cmdb_ci", "impact",
      "urgency", "priority", "assignment_group", "assigned_to", "knowledge", "u_priority_confirmation", "notify",
      "problem_id", "rfc", "vendor", "caused_by", "closed_code", "resolved_by", "resolved_at", "closed_at")
    val row = Seq("INC0000045", "New", "true", "0", "0", "0", "true", "Caller 2403", "Opened by 8", "29/2/2016 01:16",
      "Created by 6", "29/2/2016 01:23", "Updated by 21", "29/2/2016 01:23", "Phone", "Location 143", "Category 55",
      "Subcategory 170", "Symptom 72", "?", "2 - Medium", "2 - Medium", "3 - Moderate", "Group 56", "?", "true",
      "false", "Do Not Notify", "?", "?", "?", "?", "code 5", "Resolved by 149", "29/2/2016 11:29", "5/3/2016 12:00")
    val df = spark.createDataFrame(spark.sparkContext.parallelize(Seq(org.apache.spark.sql.Row.fromSeq(row))),
      org.apache.spark.sql.types.StructType(cols.map(c => org.apache.spark.sql.types.StructField(c,
        org.apache.spark.sql.types.StringType)))).withColumn("batch_id", lit("t")).withColumn("ingestion_ts", current_timestamp())
    val mapping = Seq.empty[(String, String)].toDF("category_raw", "category_target")
    val e = Cleaning.kaggleToEvents(df, mapping)
      .withColumn("opened_txt", date_format(col("opened_at"), "yyyy-MM-dd HH:mm")).head()
    assert(e.getAs[String]("priority") == "P3" && e.getAs[String]("rule_priority") == "P3")
    assert(e.getAs[String]("category") == Cleaning.NonMappe)
    assert(e.getAs[String]("caller_pid") != null && e.getAs[String]("caller_pid") != "Caller 2403")
    assert(e.getAs[String]("opened_txt") == "2016-02-29 01:16")
    assert(e.getAs[String]("assigned_to_pid") == null)
    assert(e.getAs[String]("anomaly_reasons") == null)
  }

  test("enveloppe Debezium : création, mise à jour, suppression") {
    val c = """{"before":null,"after":{"id":7,"client_id":3,"title":"PC bloqué","description":"écran noir",
      |"declared_category":"MATERIEL","impact":1,"urgency":2,"declared_critical":false,"rule_priority":"P2",
      |"status":"CREE","row_version":1,"reopen_count":0,"created_at":"2026-12-14T09:00:00Z",
      |"updated_at":"2026-12-14T09:00:00Z","is_simulated":false},"op":"c","ts_ms":1,
      |"source":{"table":"tickets","lsn":100,"ts_ms":1}}""".stripMargin.replace("\n", "")
    val d = """{"before":{"id":7,"client_id":3,"title":"PC","description":"x","impact":1,"urgency":2,
      |"declared_critical":false,"status":"CREE","row_version":2,"priority_validated":"P1",
      |"created_at":"2026-12-14T09:00:00Z","updated_at":"2026-12-14T09:05:00Z"},"after":null,"op":"d","ts_ms":2,
      |"source":{"table":"tickets","lsn":200,"ts_ms":2}}""".stripMargin.replace("\n", "")
    val ev = Cleaning.cdcTicketsToEvents(Seq(c, d).toDF("value").withColumn("batch_id", lit("b"))
      .withColumn("ingestion_ts", current_timestamp())).orderBy("event_version").collect()
    assert(ev.length == 2)
    assert(ev(0).getAs[String]("priority") == "P2" && !ev(0).getAs[Boolean]("is_deleted"))
    assert(ev(1).getAs[Boolean]("is_deleted") && ev(1).getAs[String]("priority") == "P1") // validation prioritaire
    assert(ev(0).getAs[String]("event_key") != ev(1).getAs[String]("event_key"))
  }
}
