import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.{SparkSession, DataFrame}
import org.apache.spark.sql.types._

object aug13 {
  case class Config(
                     input: String = "",
                     outValid: String = "",
                     outSuspicious: String = "",
                     highValueThreshold: Double = 500.0,
                     dateFormat: String = "yyyy-MM-dd"
                   )

  def main(args: Array[String]): Unit = {
    val config = Config(
      input = "/Users/lakshmirajendran/Downloads/ecommerce_orders_5000.csv",
      outValid = "/Users/lakshmirajendran/Downloads/ecommerce_outputvalid/valid_orders",
      outSuspicious = "/Users/lakshmirajendran/Downloads/ecommerce_outputsus/suspicious_orders",
    )
runJob(config)
    }


    def runJob(config: Config): Unit = {

      val config = new SparkConf()
      config.set("spark.app,name", "Spark-Program")
      config.set("spark.master", "local[*]")

      val spark = new SparkSession.Builder()
        .config(config)
        .getOrCreate()
      import spark.implicits._
      val schema = StructType(List(
        StructField("order_id", StringType, nullable = false),
        StructField("order_date", StringType, nullable = false), // parse later
        StructField("billing_country", StringType, nullable = false),
        StructField("delivery_country", StringType, nullable = false),
        StructField("product_id", StringType, nullable = false),
        StructField("quantity", IntegerType, nullable = false),
        StructField("unit_price", DoubleType, nullable = false),
        StructField("currency", StringType, nullable = true)
      ))

      val dfRaw = spark.read
        .format("csv")
        .option("header", "true")
        .option("mode","DROPMALFORMED")
        .option("path", "/Users/lakshmirajendran/Downloads/ecommerce_orders_5000.csv")
        .schema(schema)
        .load()

      val dfTyped = dfRaw.withColumn("order_date_parsed",
        to_date(col("order_date"), "yyyy-MM-dd"))



    val validRowExpr =
        col("order_id").isNotNull
//      &&
//        col("customer_id").isNotNull &&
//        col("order_date").isNotNull &&
//        col("billing_country").isNotNull &&
//        col("delivery_country").isNotNull &&
//        col("product_type").isNotNull &&
//        col("quantity").isNotNull && col("quantity") > 0 &&
//        col("price").isNotNull && col("unit_price") >= 0.0


    val dfValid = dfTyped
      .filter(validRowExpr)
      .drop("_corrupt_record")
      .withColumn("order_date", col("order_date_parsed"))
      .drop("order_date_parsed")

      val unitPriceCol = dfRaw("price")
      val threshold = 100
      val hvExpr = unitPriceCol >= threshold
//      val hvExpr = col("unit_price") >= lit(config.highValueThreshold)

      val orderAgg = dfValid
//        .withColumn("cross_country", (col("billing_country") =!= col("delivery_country")).cast("boolean"))
        .withColumn("hv_qty", when(hvExpr, col("quantity")).otherwise(lit(0)))
        .withColumn("hv_qty_line", when(hvExpr, col("quantity")).otherwise(lit(0)))
        .groupBy("order_id")
        .agg(
          max(col("cross_country")).alias("rule_cross_country"),
          sum(col("hv_qty")).alias("sum_hv_qty"),
          max(col("hv_qty_line")).alias("max_hv_qty_line")
        )
        .withColumn("rule_hv_unusual_qty",
          (col("sum_hv_qty") > lit(5) || col("max_hv_qty_line") > lit(5)).cast("boolean"))
        .withColumn("is_suspicious",
          (col("rule_cross_country") || col("rule_hv_unusual_qty")).cast("boolean"))

      val dfFlagged = dfValid.as("o")
        .join(orderAgg.as("f"), Seq("order_id"), "inner")
        .select(
          col("o.*"),
          col("f.rule_cross_country"),
          col("f.rule_hv_unusual_qty"),
          col("f.is_suspicious")
        )

      val dfSuspicious = dfFlagged.filter(col("is_suspicious") === true)
      val dfClean = dfFlagged.filter(col("is_suspicious") === false)

      dfClean
        .repartition(col("order_date"))
        .write
        .mode("overwrite")
        .partitionBy("order_date")
        .parquet("/Users/lakshmirajendran/Downloads/aug13_ecommerce_output1")

      dfSuspicious
        .repartition(col("order_date"))
        .write.mode("overwrite")
        .partitionBy("order_date")
        .parquet("/Users/lakshmirajendran/Downloads/aug13_ecommerce_output2")

      spark.stop()

    }




}
