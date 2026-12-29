package ma.emsi.iticket.ml

import org.apache.spark.sql.Column
import org.apache.spark.sql.catalyst.expressions.RegExpExtractAll
import org.apache.spark.sql.functions._

/**
 * Proposition de CATÉGORIE pour les tickets de l'application (exigence F04), par mots-clés.
 *
 * Le jeu Kaggle ne contient pas de texte libre : aucun modèle NLP ne peut être entraîné sans corpus
 * réel annoté (TrainCategoryNlp reste conditionnel). En attendant, une règle transparente et explicable
 * propose une catégorie à partir du titre et de la description NETTOYÉS (minuscules, données masquées).
 * La proposition est toujours soumise à la validation du technicien.
 *
 * Confiance = part des occurrences de la catégorie retenue parmi toutes les occurrences trouvées.
 */
object CategoryRules {
  val Version = "1"
  val ModelName = "rule-category-keywords"
  val MinConfidence = 0.6

  val Keywords: Seq[(String, Seq[String])] = Seq(
    "MATERIEL" -> Seq("imprimante", "écran", "ecran", "clavier", "souris", "pc", "ordinateur", "portable",
      "laptop", "scanner", "batterie", "usb", "câble", "cable", "casque", "webcam", "chargeur", "toner", "bourrage"),
    "LOGICIEL" -> Seq("outlook", "excel", "word", "powerpoint", "logiciel", "application", "appli", "teams",
      "navigateur", "chrome", "firefox", "licence", "installer", "installation", "bug", "plantage", "erp", "sap", "pdf"),
    "SYSTEME" -> Seq("windows", "serveur", "système", "systeme", "démarrage", "demarrage", "redémarre", "redemarre",
      "écran bleu", "lent", "lenteur", "mémoire", "memoire", "disque plein", "linux", "mise à jour", "messagerie"),
    "RESEAU" -> Seq("réseau", "reseau", "wifi", "wi-fi", "vpn", "internet", "dns", "proxy", "switch", "routeur",
      "latence", "déconnecté", "deconnecte", "débit", "debit"),
    "SECURITE" -> Seq("virus", "antivirus", "phishing", "hameçonnage", "malware", "ransomware", "piratage", "piraté",
      "suspect", "sécurité", "securite", "spam", "fuite"),
    "COMPTES_ACCES" -> Seq("mot de passe", "mdp", "compte", "accès", "acces", "identifiant", "login", "verrouillé",
      "verrouille", "droits", "permission", "authentification", "mfa", "expiré", "expire", "habilitation"))

  /** Mots entiers uniquement (un mot-clé n'est pas reconnu à l'intérieur d'un autre mot). */
  def pattern(words: Seq[String]): String =
    "(?iu)(?<![\\p{L}\\p{N}])(" + words.map(java.util.regex.Pattern.quote).mkString("|") + ")(?![\\p{L}\\p{N}])"

  private def occurrences(text: Column, regex: String): Column =
    size(new Column(RegExpExtractAll(text.expr, lit(regex).expr, lit(0).expr))).cast("double")

  /** @return struct(category, confidence, low_confidence), ou null si aucun mot-clé trouvé. */
  def propose(text: Column): Column = {
    val t = coalesce(text, lit(""))
    val perCat = Keywords.map { case (cat, words) => struct(occurrences(t, pattern(words)).as("n"), lit(cat).as("cat")) }
    val total = perCat.map(_.getField("n")).reduce(_ + _)
    val best = greatest(perCat: _*) // struct : comparé d'abord sur le nombre d'occurrences
    val conf = best.getField("n") / total
    when(total > 0, struct(best.getField("cat").as("category"), conf.as("confidence"),
      (conf < MinConfidence || total < 2).as("low_confidence")))
  }
}
