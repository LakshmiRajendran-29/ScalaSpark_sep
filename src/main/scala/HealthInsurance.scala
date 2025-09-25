import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object HealthInsurance {

  def main(args: Array[String]): Unit = {
    val config = new SparkConf()
    config.set("spark.app,name", "Spark-Program")
    config.set("spark.master", "local[*]")

    val spark = new SparkSession.Builder()
      .config(config)
      .getOrCreate()

    import spark.implicits._
    val schema = StructType(List(
      StructField("claim_id", StringType, nullable = true),
      StructField("patient_id", StringType, nullable = true), // parse later
      StructField("hospital_id", StringType, nullable = true),
      StructField("diagnosis", StringType, nullable = true),
      StructField("claim_date", StringType, nullable = true),
      StructField("policy_limit", DoubleType, nullable = true),
      StructField("claim_amount", DoubleType, nullable = true),
      StructField("ingest_status", StringType, nullable = true),
    ))

    val dfRaw = spark.read
      .format("csv")
      .option("header", "true")
      .option("mode", "PERMISSIVE")
      .option("path", "/Users/lakshmirajendran/Downloads/health_insurance_claims_5000.csv")
      .schema(schema)
      .load()

    val dfTyped = dfRaw.withColumn("claim_date",
      to_date(col("claim_date"), "yyyy-MM-dd"))

    val uniqueClaimsDF = dfTyped.dropDuplicates("claim_id")

    val totalClaimDF = uniqueClaimsDF.groupBy("patient_id")
      .agg(sum("claim_amount").alias("total_claim_amount"))

    val flaggedClaimsDF = uniqueClaimsDF.filter(col("claim_amount") > col("policy_limit"))
    val approvedClaimsDF = uniqueClaimsDF.filter(col("claim_amount") <= col("policy_limit"))


//    flaggedClaimsDF.show(20,false)
//    approvedClaimsDF.show(20,false)
    flaggedClaimsDF.write
      .mode("overwrite")
      .option("header",true)
      .csv("/Users/lakshmirajendran/Downloads/csv/healthInsurance/flaggedClaimsFile")

    approvedClaimsDF.write
      .mode("overwrite")
      .option("header",true)
      .csv("/Users/lakshmirajendran/Downloads/csv/healthInsurance/approvedClaimsFile")

  }

}
