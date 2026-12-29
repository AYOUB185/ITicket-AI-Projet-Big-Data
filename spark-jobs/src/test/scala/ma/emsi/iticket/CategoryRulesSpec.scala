package ma.emsi.iticket

import ma.emsi.iticket.ml.CategoryRules
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class CategoryRulesSpec extends AnyFunSuite with BeforeAndAfterAll {
  lazy val spark: SparkSession = SparkSession.builder().master("local[1]").appName("test-cat")
    .config("spark.ui.enabled", "false").getOrCreate()
  import spark.implicits._

  override def afterAll(): Unit = spark.stop()

  test("propose une catégorie par mots-clés entiers, ou rien") {
    val r = Seq("vpn déconnecté depuis le wifi, internet ok", "mot de passe expiré, compte verrouillé",
        "bonjour merci", "computer")   // « pc » ne doit pas être reconnu dans « computer »
      .toDF("t").select(CategoryRules.propose($"t").as("c")).collect().map(_.getAs[org.apache.spark.sql.Row]("c"))
    assert(r(0).getAs[String]("category") == "RESEAU" && !r(0).getAs[Boolean]("low_confidence"))
    assert(r(1).getAs[String]("category") == "COMPTES_ACCES")
    assert(r(2) == null && r(3) == null)
  }
}
