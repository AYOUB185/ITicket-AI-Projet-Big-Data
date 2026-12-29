package ma.emsi.iticket.ml

import java.nio.charset.StandardCharsets
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter

import ma.emsi.iticket.common._
import org.apache.hadoop.fs.Path
import org.apache.spark.ml.classification.{DecisionTreeClassifier, LogisticRegression, RandomForestClassifier}
import org.apache.spark.ml.feature._
import org.apache.spark.ml.evaluation.BinaryClassificationEvaluator
import org.apache.spark.ml.functions.vector_to_array
import org.apache.spark.ml.{Pipeline, PipelineModel, PipelineStage}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SparkSession}

/**
 * Entraînement Spark MLlib + évaluation + export pour MLflow.
 *
 *   --target priority   : priorité P1..P4 (comparée à la règle impact × urgence)
 *   --target sla_risk   : risque de dépassement de SLA (binaire), cible ML principale
 *                         si la priorité est entièrement déterminée par la règle.
 *
 * Protocole : séparation 60/25/15 PAR INCIDENT ET PAR PÉRIODE (ordre chronologique d'ouverture),
 * transformations ajustées sur le seul jeu d'entraînement (pipeline), pondération des classes
 * calculée sur l'entraînement, comparaison à un baseline, choix du seuil de confiance en validation.
 */
object TrainModels {
  val MinLevelCount = 20

  final case class Candidate(name: String, model: PipelineModel, valEval: EvalResult)

  def main(argv: Array[String]): Unit = {
    val a = Args.parse(argv)
    val target = a.getOrElse("target", "sla_risk")
    require(Set("priority", "sla_risk").contains(target), "--target priority|sla_risk")
    // common (défaut) = modèle servi en production ; full = analyse comparative sur l'historique seul
    val featureSet = a.getOrElse("features", "common")
    require(Set("common", "full").contains(featureSet), "--features common|full")
    val cats = Features.categoricalFor(featureSet)
    val spark = SparkSessionFactory.get(s"train-$target")
    spark.sparkContext.setCheckpointDir(s"${Config.lake}/_checkpoints/ml")

    val labelCol = if (target == "priority") "label_priority" else "label_sla_risk"
    val data = Lake.read(spark, Config.Paths.goldFeatures)
      .filter(col(labelCol).isNotNull)
      .filter(
        if (target == "sla_risk")
          col("first_status") === "CREE" &&
          col("first_delay_minutes").between(0.0, 5.0) &&
          col("label_available_at").isNotNull &&
          col("label_available_at") >= col("first_event_ts")
        else lit(true)
      )
      .withColumn("label_str", col(labelCol).cast("string"))
      .withColumn("_t", unix_timestamp(col("opened_at")).cast("double"))
      .cache()

    // ---------------------------------------------------- split chronologique par incident
    val Array(q60, q85) = data.stat.approxQuantile("_t", Array(0.60, 0.85), 0.0005)
    val train = data.filter(col("_t") <= q60)
      .filter(
        if (target == "sla_risk")
          unix_timestamp(col("label_available_at")) <= q60
        else lit(true)
      ).cache()
    val valid = data.filter(col("_t") > q60 && col("_t") <= q85)
      .filter(
        if (target == "sla_risk")
          unix_timestamp(col("label_available_at")) <= q85
        else lit(true)
      ).cache()
    val test  = data.filter(col("_t") > q85).cache()
    require(train.count() > 0, "Train vide")
    require(valid.count() > 0, "Validation vide")
    require(test.count() > 0, "Test vide")

    if (target == "sla_risk") {
      Seq("train" -> train, "valid" -> valid, "test" -> test)
        .foreach { case (name, split) =>
          require(
            split.select("label_str").distinct().count() == 2,
            s"Classes SLA incompletes dans $name"
          )
          println(s"[distribution] $name")
          split.groupBy("label_str").count().show(false)
        }

      val lateTrain = train.filter(
        unix_timestamp(col("label_available_at")) > q60
      ).count()

      val lateValid = valid.filter(
        unix_timestamp(col("label_available_at")) > q85
      ).count()

      require(lateTrain == 0, "Fuite temporelle train")
      require(lateValid == 0, "Fuite temporelle validation")

      println(s"[temporal] late_train=$lateTrain late_valid=$lateValid")
      println(s"[eligible] incidents=${data.count()}")
    }

    val overlap = train.select("incident_id").intersect(test.select("incident_id")).count()
    require(overlap == 0, s"Fuite : $overlap incidents communs train/test")

    val overlapTrainValid = train.select("incident_id")
      .intersect(valid.select("incident_id")).count()

    val overlapValidTest = valid.select("incident_id")
      .intersect(test.select("incident_id")).count()

    require(overlapTrainValid == 0, "Fuite train/validation")
    require(overlapValidTest == 0, "Fuite validation/test")

    require(
      data.count() == data.select("incident_id").distinct().count(),
      "Identifiants incidents dupliques"
    )

    println("[leakage] overlap_train_test=0")
    println("[leakage] overlap_train_valid=0")
    println("[leakage] overlap_valid_test=0")
    println(s"[split] train=${train.count()} valid=${valid.count()} test=${test.count()}")

    // ---------------------------------------------------- pondération (déséquilibre) sur train
    val counts = train.groupBy("label_str").count().collect().map(r => r.getString(0) -> r.getLong(1)).toMap
    val nTrain = counts.values.sum.toDouble
    val weights = counts.map { case (k, v) => k -> nTrain / (counts.size * v) }
    val wExpr = weights.foldLeft(lit(1.0)) { case (acc, (k, w)) => when(col("label_str") === k, w).otherwise(acc) }
    val trainW = train.withColumn("w", wExpr)

    // ---------------------------------------------------- étapes communes (ajustées sur train)
    val rareSql = rareLevelTransformer(train, cats)
    val bucketCols = cats.map(_ + "_b")
    val idxCols = cats.map(_ + "_idx")
    val indexer = new StringIndexer().setInputCols(bucketCols.toArray).setOutputCols(idxCols.toArray)
      .setHandleInvalid("keep")
    val labelIdx = new StringIndexer().setInputCol("label_str").setOutputCol("label")
      .setStringOrderType("alphabetAsc").fit(train)
    val toLabel = new IndexToString().setInputCol("prediction").setOutputCol("pred_label")
      .setLabels(labelIdx.labelsArray(0))
    val maxCard = cats.map(c =>
      train.select(col(c)).distinct().count()).max.toInt + 2

    val lr: Array[PipelineStage] = Array(rareSql, indexer,
      new OneHotEncoder().setInputCols(idxCols.toArray).setOutputCols(idxCols.map(_ + "_ohe").toArray)
        .setHandleInvalid("keep"),
      new VectorAssembler().setInputCols((idxCols.map(_ + "_ohe") ++ Features.NumericCols).toArray)
        .setOutputCol("features"),
      new LogisticRegression().setWeightCol("w").setMaxIter(50).setRegParam(0.01)
        .setElasticNetParam(0.0).setFamily("multinomial"),
      toLabel)
    val rf: Array[PipelineStage] = Array(rareSql, indexer,
      new VectorAssembler().setInputCols((idxCols ++ Features.NumericCols).toArray).setOutputCol("features"),
      new RandomForestClassifier().setWeightCol("w").setNumTrees(30).setMaxDepth(6)
        .setMaxBins(math.max(32, math.min(maxCard, 1024))).setSeed(42L),
      toLabel)

    val dt: Array[PipelineStage] = Array(rareSql, indexer,
      new VectorAssembler().setInputCols((idxCols ++ Features.NumericCols).toArray)
        .setOutputCol("features"),
      new DecisionTreeClassifier().setWeightCol("w").setMaxDepth(6)
        .setMaxBins(math.max(32, math.min(maxCard, 1024))).setSeed(42L),
      toLabel)

    val candidates = Seq("logistic_regression" -> lr, "decision_tree" -> dt, "random_forest" -> rf).map { case (n, stages) =>
      // L'indexeur de label n'est PAS dans le pipeline : l'inférence n'a pas besoin du label
      val startedAt = System.nanoTime()

      val m = new Pipeline().setStages(stages).fit(labelIdx.transform(trainW))

      val trainingSeconds =
        (System.nanoTime() - startedAt) / 1e9

      println(f"[training] $n duration=${trainingSeconds}%.2f s")

      if (target == "sla_risk") {
        val scored = labelIdx.transform(
          m.transform(valid)
        ).withColumn(
          "risk_score",
          vector_to_array(col("probability")).getItem(1)
        ).cache()

        val evaluator = new BinaryClassificationEvaluator()
          .setLabelCol("label")
          .setRawPredictionCol("risk_score")

        val aucRoc = evaluator
          .setMetricName("areaUnderROC")
          .evaluate(scored)

        val aucPr = evaluator
          .setMetricName("areaUnderPR")
          .evaluate(scored)

        println(f"[auc] $n ROC=$aucRoc%.4f PR=$aucPr%.4f")

        scored.unpersist()
      }
      val ev = Metrics.evaluate(m.transform(valid).select(col("label_str").as("truth"), col("pred_label").as("pred")))
      println(f"[valid] $n%-20s F1 macro=${ev.f1Macro}%.4f accuracy=${ev.accuracy}%.4f")
      Candidate(n, m, ev)
    }
    // Sélection sur la validation : F1 macro, puis rappel des critiques (P1) / des risques (1.0)
    val critical = if (target == "priority") "P1" else "1.0"
    val best = candidates.maxBy(c => (BigDecimal(c.valEval.f1Macro).setScale(3, BigDecimal.RoundingMode.HALF_UP),
      c.valEval.recallOf(critical)))

    // ---------------------------------------------------- seuil de confiance (validation)
    val validScored = withConfidence(best.model.transform(valid))
    val threshold = chooseThreshold(validScored)

    if (threshold > 1.0) {
      println("[confidence] Aucun seuil acceptable en validation")
      println("[confidence] Validation humaine requise")
    } else {
      println(s"[confidence] Seuil retenu : $threshold")
    }

    // ---------------------------------------------------- test indépendant + baseline
    val testScored = withConfidence(best.model.transform(test))
    val testEval = Metrics.evaluate(testScored.select(col("label_str").as("truth"), col("pred_label").as("pred")))
    val baselineName = if (target == "priority") "rule_impact_x_urgency" else "majority_class"
    val baselineEval = if (target == "priority")
      Metrics.evaluate(test.select(col("label_str").as("truth"), col("rule_priority").as("pred")))
    else {
      val maj = counts.maxBy(_._2)._1
      Metrics.evaluate(test.select(col("label_str").as("truth"), lit(maj).as("pred")))
    }
    val ruleAgreement = if (target == "priority")
      data.filter(col("rule_priority").isNotNull)
        .agg(avg(when(col("rule_priority") === col("label_str"), 1.0).otherwise(0.0))).head().getDouble(0)
    else -1.0
    val coverage = testScored.agg(avg(when(col("confidence") >= threshold, 1.0).otherwise(0.0))).head().getDouble(0)

    println(f"[test] ${best.name} F1 macro=${testEval.f1Macro}%.4f acc=${testEval.accuracy}%.4f | " +
      f"baseline $baselineName F1 macro=${baselineEval.f1Macro}%.4f | seuil=$threshold%.2f couverture=$coverage%.2f")

    // ---------------------------------------------------- export (modèle + métriques) pour MLflow
    val modelName = (if (target == "priority") "iticket-priority" else "iticket-sla-risk") +
      (if (featureSet == "full") "-full" else "")
    val runId = s"$target-${LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))}"
    val runDir = s"${Config.Paths.models}/$modelName/runs/$runId"
    best.model.write.overwrite().save(s"$runDir/model")

    val labels = labelIdx.labelsArray(0)
    val json =
      s"""{
         |"model_name":"$modelName","run_id":"$runId","target":"$target","algorithm":"${best.name}",
         |"params":{"min_level_count":$MinLevelCount,"split":"60/25/15 chronologique avec controle des labels SLA",
         |  "split_t60":$q60,"split_t85":$q85,"class_weights":"${weights.map { case (k, v) => f"$k=$v%.3f" }.mkString(";")}",
         |  "lr_reg_param":0.01,"lr_max_iter":50,"dt_max_depth":6,"rf_num_trees":30,"rf_max_depth":6,"feature_set":"$featureSet","features":"${(cats ++ Features.NumericCols).mkString(",")}"},
         |"data":{"n_train":${train.count()},"n_valid":${valid.count()},"n_test":${test.count()},
         |  "features_table":"${Config.Paths.goldFeatures}"},
         |"labels":[${labels.map("\"" + _ + "\"").mkString(",")}],
         |"positive_label":"${if (target == "sla_risk") "1.0" else ""}",
         |"confidence_threshold":$threshold,"test_coverage_at_threshold":$coverage,
         |"rule_agreement":$ruleAgreement,
         |"rule_determined":${target == "priority" && ruleAgreement >= 0.99},
         |"validation":{${candidates.map(c => "\"" + c.name + "\":" + c.valEval.toJson).mkString(",")}},
         |"test":${testEval.toJson},
         |"baseline":{"name":"$baselineName","test":${baselineEval.toJson}}
         |}""".stripMargin
    writeText(spark, s"$runDir/metrics.json", json)
    // Dernière ligne lue par Airflow (XCom) pour l'étape MLflow
    println(s"RUN_DIR=$runDir")
    train.unpersist()
    valid.unpersist()
    test.unpersist()
    data.unpersist()
    spark.stop()
  }

  /** Regroupe les modalités rares (< MinLevelCount sur train) dans __RARE__, intégré au PipelineModel. */
  def rareLevelTransformer(train: DataFrame, cats: Seq[String]): SQLTransformer = {
    val cases = cats.map { c =>
      val keep = train.groupBy(c).count().filter(col("count") >= MinLevelCount).select(c)
        .collect().map(_.getString(0)).filter(_ != null)
      val list = if (keep.isEmpty) "'__none__'" else keep.map(v => "'" + v.replace("'", "''") + "'").mkString(",")
      s"CASE WHEN `$c` IN ($list) THEN `$c` ELSE '__RARE__' END AS `${c}_b`"
    }
    new SQLTransformer().setStatement(s"SELECT *, ${cases.mkString(", ")} FROM __THIS__")
  }

  def withConfidence(df: DataFrame): DataFrame =
    df.withColumn("_p", vector_to_array(col("probability")))
      .withColumn("confidence", array_max(col("_p")))

  /** Plus petit seuil tel que la précision des prédictions retenues >= 0,90 avec >= 50 % de couverture. */
  def chooseThreshold(scored: DataFrame): Double = {
    val rows = scored.select(col("confidence"), (col("pred_label") === col("label_str")).as("ok")).collect()
      .map(r => (r.getDouble(0), r.getBoolean(1)))
    if (rows.isEmpty) return 1.01
    val grid = (30 to 95 by 5).map(_ / 100.0)
    grid.find { t =>
      val kept = rows.filter(_._1 >= t)
      kept.length >= rows.length * 0.5 && kept.count(_._2).toDouble / math.max(1, kept.length) >= 0.90
    }.getOrElse(1.01)
  }

  def writeText(spark: SparkSession, path: String, content: String): Unit = {
    val p = new Path(path)
    val fs = p.getFileSystem(spark.sparkContext.hadoopConfiguration)
    val out = fs.create(p, true)
    try out.write(content.getBytes(StandardCharsets.UTF_8)) finally out.close()
  }
}
