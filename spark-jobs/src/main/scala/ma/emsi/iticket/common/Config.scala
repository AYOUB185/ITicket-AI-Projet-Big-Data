package ma.emsi.iticket.common

/** Configuration centralisée, lue depuis l'environnement (secrets externalisés). */
object Config {
  private def env(k: String, default: String): String = sys.env.getOrElse(k, default)

  val lake: String        = env("ITICKET_LAKE", "/lakehouse")
  /** Format de stockage : "delta" en production ; "parquet" uniquement pour les tests locaux. */
  val lakeFormat: String  = env("ITICKET_LAKE_FORMAT", "delta")

  val pgUrl: String       = env("ITICKET_PG_URL", "jdbc:postgresql://localhost:5432/iticket")
  val pgUser: String      = env("ITICKET_PG_USER", "iticket")
  val pgPassword: String  = env("ITICKET_PG_PASSWORD", "")
  val kafka: String       = env("ITICKET_KAFKA", "localhost:29092")
  val pseudoSecret: String = env("PSEUDO_SECRET", "dev-only-secret")
  val rawDir: String      = env("ITICKET_RAW_DIR", "/data/raw")
  val referenceDir: String = env("ITICKET_REF_DIR", "/data/reference")
  val nlpCorpus: Option[String] = sys.env.get("ITICKET_NLP_CORPUS").filter(_.nonEmpty)

  val kafkaTopics: String = "iticket.public.tickets,iticket.public.ticket_events"

  /** Chemins du Lakehouse (Medallion). */
  object Paths {
    // Bronze : brut, accès restreint
    val bronzeKaggle   = s"$lake/bronze/kaggle_events"
    val bronzeCdc      = s"$lake/bronze/cdc_events"
    // Candidats Silver (produits par Scala, contrôlés par Great Expectations)
    val candidates     = s"$lake/silver/_candidates"
    val admittedStage  = s"$lake/silver/_admitted_stage"
    val quarantine     = s"$lake/quarantine/rejected"
    val gxRuns         = s"$lake/quality/gx_runs"
    // Silver
    val silverEvents   = s"$lake/silver/ticket_events"
    val silverCurrent  = s"$lake/silver/tickets_current"
    val silverInterv   = s"$lake/silver/interventions"
    // Gold
    val goldFact       = s"$lake/gold/fact_tickets"
    val goldDimDate    = s"$lake/gold/dim_date"
    val goldDimCat     = s"$lake/gold/dim_categorie"
    val goldDimPrio    = s"$lake/gold/dim_priorite"
    val goldDimTech    = s"$lake/gold/dim_technicien"
    val goldDimStatut  = s"$lake/gold/dim_statut"
    val goldCube       = s"$lake/gold/cube_tickets"
    val goldKpiDaily   = s"$lake/gold/kpi_daily"
    val goldKpiTech    = s"$lake/gold/kpi_technicien"
    val goldPredictions = s"$lake/gold/predictions"
    val goldFeatures   = s"$lake/gold/ml_features"
    // Rapports qualité
    val profiling      = s"$lake/quality/profiling"
    val qualityReport  = s"$lake/gold/quality_report"
    // Modèles
    val models         = s"$lake/models"
    // Checkpoints streaming (persistants)
    val checkpoints    = s"$lake/_checkpoints"
  }
}
