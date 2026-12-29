package ma.emsi.iticket.ml

import ma.emsi.iticket.common._
import org.apache.spark.ml.Pipeline
import org.apache.spark.ml.classification.{LogisticRegression, NaiveBayes}
import org.apache.spark.ml.feature._
import org.apache.spark.sql.functions._

/**
 * Classifieur NLP de catégorie — CONDITIONNEL (cahier des charges §07).
 * Ne s'exécute que si un corpus réel, licencié et annoté est fourni : ITICKET_NLP_CORPUS=<csv text,label>.
 * Les étiquettes doivent appartenir à la taxonomie ITicket ; aucune étiquette n'est inventée.
 * Les négations (ne, pas, not, no...) sont CONSERVÉES (retirées de la liste de mots vides).
 */
object TrainCategoryNlp {
  val Negations = Set("ne", "pas", "n", "non", "jamais", "aucun", "not", "no", "never", "nor", "don't", "can't")

  def main(argv: Array[String]): Unit = {
    val spark = SparkSessionFactory.get("train-nlp")
    Config.nlpCorpus match {
      case None =>
        println("[nlp] ITICKET_NLP_CORPUS non défini : entraînement NLP ignoré (conditionnel)."); spark.stop(); return
      case Some(path) =>
        val raw = spark.read.option("header", "true").option("multiLine", "true").csv(path)
          .select(Cleaning.cleanText(col("text")).as("text"), upper(trim(col("label"))).as("label_str"))
          .filter(col("text").isNotNull && col("label_str").isin(Cleaning.Taxonomy: _*))
        val Array(train, valid, test) = raw.randomSplit(Array(0.7, 0.15, 0.15), seed = 42L)
        val stop = (StopWordsRemover.loadDefaultStopWords("french") ++
          StopWordsRemover.loadDefaultStopWords("english")).filterNot(Negations.contains)
        val labelIdx = new StringIndexer().setInputCol("label_str").setOutputCol("label").fit(train)
        val common = Array(
          new RegexTokenizer().setInputCol("text").setOutputCol("tok").setPattern("[^\\p{L}\\p{N}']+"),
          new StopWordsRemover().setInputCol("tok").setOutputCol("tok_f").setStopWords(stop),
          new HashingTF().setInputCol("tok_f").setOutputCol("tf").setNumFeatures(1 << 16),
          new IDF().setInputCol("tf").setOutputCol("features").setMinDocFreq(2))
        val toLabel = new IndexToString().setInputCol("prediction").setOutputCol("pred_label")
          .setLabels(labelIdx.labelsArray(0))
        val algos = Seq(
          "logistic_regression" -> new LogisticRegression().setMaxIter(100).setRegParam(0.05),
          "naive_bayes" -> new NaiveBayes().setModelType("multinomial"))
        val scored = algos.map { case (n, est) =>
          val m = new Pipeline().setStages(common ++ Array(est, toLabel)).fit(labelIdx.transform(train))
          (n, m, Metrics.evaluate(m.transform(valid).select(col("label_str").as("truth"), col("pred_label").as("pred"))))
        }
        val (bestName, bestModel, _) = scored.maxBy(_._3.f1Macro)
        val testEval = Metrics.evaluate(bestModel.transform(test)
          .select(col("label_str").as("truth"), col("pred_label").as("pred")))
        val runId = s"nlp-${System.currentTimeMillis()}"
        val runDir = s"${Config.Paths.models}/iticket-category-nlp/runs/$runId"
        bestModel.write.overwrite().save(s"$runDir/model")
        TrainModels.writeText(spark, s"$runDir/metrics.json",
          s"""{"model_name":"iticket-category-nlp","run_id":"$runId","target":"category","algorithm":"$bestName",
             |"params":{"num_features":65536,"split":"70/15/15 aléatoire"},"labels":[${labelIdx.labelsArray(0).map("\"" + _ + "\"").mkString(",")}],
             |"confidence_threshold":0.5,"rule_determined":false,"test":${testEval.toJson},
             |"baseline":{"name":"none","test":{"f1_macro":0}}}""".stripMargin)
        println(f"[nlp] $bestName F1 macro test=${testEval.f1Macro}%.4f")
        println(s"RUN_DIR=$runDir")
        spark.stop()
    }
  }
}
