package ma.emsi.iticket.ml

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

/** Métriques de classification : F1 macro, précision/rappel par classe, matrice de confusion, accuracy. */
final case class ClassMetric(label: String, precision: Double, recall: Double, f1: Double, support: Long)
final case class EvalResult(accuracy: Double, f1Macro: Double, perClass: Seq[ClassMetric],
                            confusion: Seq[(String, String, Long)], n: Long) {
  def toJson: String = {
    def q(s: String) = "\"" + s.replace("\"", "\\\"") + "\""
    val pc = perClass.map(c =>
      s"""{"label":${q(c.label)},"precision":${c.precision},"recall":${c.recall},"f1":${c.f1},"support":${c.support}}""")
      .mkString("[", ",", "]")
    val cm = confusion.map { case (t, p, n) => s"""{"true":${q(t)},"pred":${q(p)},"n":$n}""" }.mkString("[", ",", "]")
    s"""{"accuracy":$accuracy,"f1_macro":$f1Macro,"n":$n,"per_class":$pc,"confusion":$cm}"""
  }
  def recallOf(label: String): Double = perClass.find(_.label == label).map(_.recall).getOrElse(0d)
}

object Metrics {
  /** @param df colonnes texte `truth` et `pred` */
  def evaluate(df: DataFrame, truthCol: String = "truth", predCol: String = "pred"): EvalResult = {
    val cm = df.groupBy(col(truthCol).cast("string").as("t"), col(predCol).cast("string").as("p"))
      .count().collect().map(r => (r.getString(0), r.getString(1), r.getLong(2))).toSeq
    val labels = (cm.map(_._1) ++ cm.map(_._2)).filter(_ != null).distinct.sorted
    val n = cm.map(_._3).sum
    val correct = cm.filter(x => x._1 == x._2).map(_._3).sum
    val per = labels.map { l =>
      val tp = cm.filter(x => x._1 == l && x._2 == l).map(_._3).sum.toDouble
      val predP = cm.filter(_._2 == l).map(_._3).sum.toDouble
      val actP = cm.filter(_._1 == l).map(_._3).sum
      val p = if (predP == 0) 0d else tp / predP
      val r = if (actP == 0) 0d else tp / actP
      val f = if (p + r == 0) 0d else 2 * p * r / (p + r)
      ClassMetric(l, p, r, f, actP)
    }
    // Macro sur les classes réellement présentes dans la vérité terrain
    val present = per.filter(_.support > 0)
    EvalResult(if (n == 0) 0 else correct.toDouble / n,
      if (present.isEmpty) 0 else present.map(_.f1).sum / present.size, per, cm, n)
  }
}
