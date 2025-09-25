import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, SparkSession, Column}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import DataQualityFramework._


object DataQualityFramework {

  def main(arg:Array[String]): Unit = {

      val sparkconf =  new SparkConf()
      sparkconf.set("spark.app.name","SaltingGroupBY")
      sparkconf.set("spark.sql.shuffle.partitions","100")
      sparkconf.set("spark.master","local[*]")

      val spark = SparkSession.builder()
        .config(sparkconf)
        .getOrCreate()

    import spark.implicits._

    case class DQResult(
                         totalRecords: Long,
                         validRecords: Long,
                         invalidRecords: Long,
                         accuracyPct: Double,
                         completenessPct: Double,
                         duplicatePct: Double
                       )

    /**
     * Run data quality checks and return metrics
     */
    def runDQChecks(df: DataFrame, primaryKeys: Seq[String], validationRules: Seq[String => Column]): DQResult = {

      // --- Total Records ---
      val totalRecords = df.count()

      // --- Completeness (no nulls in key fields) ---
      val nonNullDF = df.filter(primaryKeys.map(c => col(c).isNotNull).reduce(_ && _))
      val completenessPct = (nonNullDF.count().toDouble / totalRecords) * 100

      // --- Duplicate Check ---
      val duplicateCount = df.count() - df.dropDuplicates(primaryKeys).count()
      val duplicatePct = (duplicateCount.toDouble / totalRecords) * 100

      // --- Apply Validation Rules ---
      val validatedDF = validationRules.foldLeft(df) { (tempDF, rule) =>
        tempDF.filter(rule(""))
      }

      val validRecords = validatedDF.count()
      val invalidRecords = totalRecords - validRecords
      val accuracyPct = (validRecords.toDouble / totalRecords) * 100

      // --- Return Metrics ---
      DQResult(totalRecords, validRecords, invalidRecords, accuracyPct, completenessPct, duplicatePct)
    }


    // Sample Data
    val df = Seq(
      ("USA", Some(100), "txn1"),
      ("USA", None, "txn2"), // null amount
      ("INDIA", Some(200), "txn3"),
      ("FRANCE", Some(-50), "txn4"),                     // negative amount
      ("USA", Some(100), "txn1")                         // duplicate txn_id
    ).toDF("country", "amount", "txn_id")

    // Validation rules (customizable)
    val rules: Seq[String => Column] = Seq(
      _ => col("country").isNotNull,
      _ => col("amount").isNotNull,
      _ => col("amount") > 0
    )

    // Run DQ checks
    val dqResult = runDQChecks(df, Seq("txn_id"), rules)

    // Print Results
    println(s"Total Records     = ${dqResult.totalRecords}")
    println(s"Valid Records     = ${dqResult.validRecords}")
    println(s"Invalid Records   = ${dqResult.invalidRecords}")
    println(f"Accuracy %%        = ${dqResult.accuracyPct}%.2f")
    println(f"Completeness %%   = ${dqResult.completenessPct}%.2f")
    println(f"Duplicates %%     = ${dqResult.duplicatePct}%.2f")
  }

  }
