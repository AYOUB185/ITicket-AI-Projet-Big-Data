package ma.emsi.iticket.common

import io.delta.tables.DeltaTable
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}

/**
 * Accès au Lakehouse. Toutes les écritures passent par ici pour garantir :
 *  - l'idempotence (MERGE sur clé stable, replaceWhere par lot),
 *  - le remplacement atomique (overwrite Delta = nouvelle version transactionnelle),
 *  - l'ordre des versions (une mise à jour plus ancienne n'écrase jamais une plus récente).
 */
object Lake {
  private def isDelta = Config.lakeFormat == "delta"

  def exists(spark: SparkSession, path: String): Boolean = {
    val p = new Path(path)
    val fs = p.getFileSystem(spark.sparkContext.hadoopConfiguration)
    if (isDelta) fs.exists(new Path(path, "_delta_log")) else fs.exists(p)
  }

  def read(spark: SparkSession, path: String): DataFrame =
    spark.read.format(Config.lakeFormat).load(path)

  def readOrEmpty(spark: SparkSession, path: String, like: => DataFrame): DataFrame =
    if (exists(spark, path)) read(spark, path) else like.limit(0)

  def append(df: DataFrame, path: String, partitionBy: Seq[String] = Nil): Unit =
    df.write.format(Config.lakeFormat).mode(SaveMode.Append).partitionBy(partitionBy: _*).save(path)

  /** Remplacement atomique de toute la table (une seule transaction Delta). */
  def overwrite(df: DataFrame, path: String, partitionBy: Seq[String] = Nil): Unit =
    df.write.format(Config.lakeFormat).mode(SaveMode.Overwrite)
      .option("overwriteSchema", "true").partitionBy(partitionBy: _*).save(path)

  /** Remplacement idempotent d'un lot : rejouer le même lot ne duplique rien. */
  def replaceBatch(df: DataFrame, path: String, batchId: String): Unit = {
    val clean = batchId.replace("'", "")
    if (isDelta && exists(df.sparkSession, path))
      df.write.format("delta").mode(SaveMode.Overwrite)
        .option("replaceWhere", s"batch_id = '$clean'").save(path)
    else if (isDelta) append(df, path)
    else {
      val others = readOrEmpty(df.sparkSession, path, df).filter(col("batch_id") =!= clean)
      swap(df.sparkSession, others.unionByName(df, allowMissingColumns = true), path)
    }
  }

  /**
   * MERGE idempotent et ordonné :
   *  - insère les clés nouvelles ;
   *  - met à jour une clé existante uniquement si la version entrante est plus récente.
   * Les doublons à l'intérieur du lot entrant sont d'abord réduits à la version la plus récente.
   */
  def mergeLatest(spark: SparkSession, updates: DataFrame, path: String,
                  keys: Seq[String], versionCols: Seq[String]): Unit = {
    val order = versionCols.map(c => col(c).desc_nulls_last)
    val w = Window.partitionBy(keys.map(col): _*).orderBy(order: _*)
    val latest = updates.withColumn("_rn", row_number().over(w)).filter(col("_rn") === 1).drop("_rn")

    if (!exists(spark, path)) { overwrite(latest, path); return }

    if (isDelta) {
      val cond = keys.map(k => s"t.`$k` <=> s.`$k`").mkString(" AND ")
      val newer = versionCols.zipWithIndex.map { case (c, i) =>
        val eqPrefix = versionCols.take(i).map(p => s"s.`$p` <=> t.`$p`")
        (eqPrefix :+ s"s.`$c` > t.`$c`").mkString("(", " AND ", ")")
      }.mkString(" OR ")
      DeltaTable.forPath(spark, path).as("t")
        .merge(latest.as("s"), cond)
        .whenMatched(newer).updateAll()
        .whenNotMatched().insertAll()
        .execute()
    } else {
      val all = read(spark, path).unionByName(latest, allowMissingColumns = true)
      swap(spark, all.withColumn("_rn", row_number().over(w)).filter(col("_rn") === 1).drop("_rn"), path)
    }
  }

  /** Insertion des seules clés absentes (événements immuables) : rejouer un lot n'ajoute rien. */
  def insertNew(spark: SparkSession, updates: DataFrame, path: String, keys: Seq[String]): Unit = {
    val dedup = updates.dropDuplicates(keys)
    if (!exists(spark, path)) { overwrite(dedup, path); return }
    if (isDelta) {
      val cond = keys.map(k => s"t.`$k` <=> s.`$k`").mkString(" AND ")
      DeltaTable.forPath(spark, path).as("t").merge(dedup.as("s"), cond)
        .whenNotMatched().insertAll().execute()
    } else {
      val existing = read(spark, path)
      val fresh = dedup.join(existing.select(keys.map(col): _*), keys, "left_anti")
      append(fresh, path)
    }
  }

  /** Mode test (parquet) : écrit dans un chemin temporaire puis échange. */
  private def swap(spark: SparkSession, df: DataFrame, path: String): Unit = {
    val tmp = path + "__tmp"
    df.write.mode(SaveMode.Overwrite).format(Config.lakeFormat).save(tmp)
    val fs = new Path(path).getFileSystem(spark.sparkContext.hadoopConfiguration)
    fs.delete(new Path(path), true)
    fs.rename(new Path(tmp), new Path(path))
  }
}
