import jdk.nashorn.internal.runtime.regexp.joni.constants
import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{BooleanType, DateType, DoubleType, IntegerType, StringType, StructField, StructType}

object RetailCustomer {

  def main(args: Array[String]): Unit = {
    val sparkconf =new SparkConf()
    sparkconf.set("spark.app,name","Spark-Program")
    sparkconf.set("spark.master","local[*]")

    val spark = new SparkSession.Builder()
      .config(sparkconf)
      .getOrCreate()

    val salesSchema = StructType(Seq(
      StructField("order_id", StringType, true),
      StructField("customer_id", StringType, true),
      StructField("purchase_date", DateType, true),
      StructField("product_category", StringType, true),
      StructField("product_name", StringType, true),
      StructField("quantity", IntegerType, true),
      StructField("unit_price", DoubleType, true),
      StructField("discount_pct", DoubleType, true),
      StructField("total_amount", DoubleType, true),
      StructField("is_returned", BooleanType, true),
      StructField("payment_method", StringType, true),
      StructField("channel", StringType, true),
      StructField("country", StringType, true),
      StructField("_corrupt_record", StringType,true)
    ))

    val dfCSV = spark.read
      .format("csv")
      .option("header", "true")
      .option("mode", "PERMISSIVE")       // keep the invalid Record
      .option("path", "/Users/lakshmirajendran/Downloads/Retail_purchases_1000 .csv")
      .schema(salesSchema)
      .load()

    val dfJSON = spark.read
      .schema(salesSchema)
      .json("/Users/lakshmirajendran/Downloads/csvjson.json")

    val dfUnified = dfCSV.unionByName(dfJSON)

//    •	Recency → Days since last purchase
//    •	Frequency → Number of purchases in period
//    •	Monetary → Total spend

    val dfRFM = dfUnified.groupBy("customer_id")
        .agg(
          datediff(current_date(),max(col("purchase_date"))).alias("Recency"),
          countDistinct("order_id").alias("frequency"),
          round(sum("total_amount")).alias("monetary")
        )

//    dfRFM.show(10)
    val dfRFMScore = dfRFM
      .withColumn("recency_score",
        when(col("recency") <= 30, "High Value")
          .when(col("recency") <= 90, "Medium Value")
          .otherwise("Low Value")
      )
      .withColumn("frequency_score",
        when(col("frequency") >= 20, "High Value")
          .when(col("frequency") >= 10, "Medium Value")
          .otherwise("Low Value")
      )
      .withColumn("monetary_score",
        when(col("monetary") >= 5000, "High Value")
          .when(col("monetary") >= 1000, "Medium Value")
          .otherwise("Low Value")
      )
    dfRFMScore.show(10)
  }



}
