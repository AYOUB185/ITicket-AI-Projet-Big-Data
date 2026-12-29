package ma.emsi.iticket.common

/** Parseur minimal : --cle valeur --drapeau */
final case class Args(values: Map[String, String]) {
  def get(k: String): Option[String] = values.get(k)
  def apply(k: String): String =
    values.getOrElse(k, throw new IllegalArgumentException(s"Argument obligatoire manquant : --$k"))
  def getOrElse(k: String, d: String): String = values.getOrElse(k, d)
  def flag(k: String): Boolean = values.get(k).contains("true")
}

object Args {
  def parse(a: Array[String]): Args = {
    val m = scala.collection.mutable.Map[String, String]()
    var i = 0
    while (i < a.length) {
      val k = a(i).stripPrefix("--")
      if (i + 1 < a.length && !a(i + 1).startsWith("--")) { m(k) = a(i + 1); i += 2 }
      else { m(k) = "true"; i += 1 }
    }
    Args(m.toMap)
  }
}
