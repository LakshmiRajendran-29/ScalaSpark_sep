
import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._

object ecommerce_aug13 {

  def main(args: Array[String]): Unit = {
    val config = new SparkConf()
    config.set("spark.app,name", "Spark-Program")
    config.set("spark.master", "local[*]")

    val spark = new SparkSession.Builder()
      .config(config)
      .getOrCreate()

    import spark.implicits._
    val schema = StructType(List(
      StructField("order_id", StringType, nullable = true),
      StructField("customer_id", StringType, nullable = true), // parse later
      StructField("order_date", StringType, nullable = true),
      StructField("billing_country", StringType, nullable = true),
      StructField("delivery_country", StringType, nullable = true),
      StructField("product_type", StringType, nullable = true),
      StructField("product_name", StringType, nullable = true),
      StructField("quantity",IntegerType , nullable = true),
      StructField("price", DoubleType, nullable = true),
        StructField("_corrupt_record",StringType,nullable = true)
    ))

    val dfRaw = spark.read
      .format("csv")
      .option("header", "true")
      .option("mode", "PERMISSIVE")
      .option("path", "/Users/lakshmirajendran/Downloads/ecommerce_orders_5000.csv")
      .schema(schema)
      .load()

    // Corrupted rows
    val corruptDF = dfRaw.filter(col("_corrupt_record").isNotNull).count()

    // Clean rows
    val cleanDF = dfRaw.filter(col("_corrupt_record").isNull).count()

    println(s"Number of corrupted rows: $corruptDF")

    println(s"Number of corrupted rows: $cleanDF")



    val dfTyped = dfRaw.withColumn("order_date",
            to_date(col("order_date"), "yyyy-MM-dd"))

    val dftrimmed = dfTyped.withColumn("billing_country", trim(col("billing_country")))
      .withColumn("delivery_country", trim(col("delivery_country")))

    val dfcleaned = dftrimmed.withColumn("billing_country", upper(col("billing_country")))
      .withColumn("delivery_country", upper(col("delivery_country")))


    val dfSuspicious = dfcleaned.filter(
      (col("billing_country") =!= col("delivery_country")) && (col("quantity") > 5)
    )

    val dfValid = dfcleaned.filter(
      (col("billing_country") === col("delivery_country")) && (col("quantity") <= 5)
    )

//    dfSuspicious.show(10, false)
//    dfValid.show(20,false)
//    dfValid.write
//      .mode("overwrite")
//      .parquet("/Users/lakshmirajendran/Downloads/ecommerce/dfvalidFile")
//
//    dfSuspicious.write
//      .mode("overwrite")
//      .parquet("/Users/lakshmirajendran/Downloads/ecommerce/dfvSuspiciousFile")


  }

}
