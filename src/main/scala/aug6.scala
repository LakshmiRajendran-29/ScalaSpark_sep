import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window

object aug6 {

  def main(args: Array[String]): Unit = {

      val sparkconfig = new SparkConf()
      sparkconfig.set("Spark.app.name","Spark-app")
      sparkconfig.set("spark.master","local[*]")

    val spark = new SparkSession.Builder()
      .config(sparkconfig)
      .getOrCreate()

    import spark.implicits._

    val customersOpt = List(
      (1, "karthik", Some("2023-01-15")),
      (2, "Mohan", Some("2023-02-10")),
      (3, "Vinay", None) // Missing value
    ).toDF("cust_id","name","signup_date")

//    customersOpt.show()


    val order = List(
      (1, "electronics", Some(300.50), "2023-01-20"),
      (1, "clothing", None, "2023-01-25"),
      (2, "groceries", Some(120.00), "2023-02-15"),
      (3, "clothing", Some(50.00), "2023-02-20")
    ).toDF("cust_id","product_type","sale","order_date")

    // Step 1: Handle null sales → replace with 0.0
    val ordersHandled = order.withColumn("sale", coalesce(col("sale").cast("double"),lit(0.0)))

    val dateHandling = customersOpt.withColumn("signup_date",coalesce(col("signup_date"),lit("2023-01-01")))
    dateHandling.show()

    // Step 2: Calculate total sales per customer & product type
    val salesPerCustomer = ordersHandled
      .groupBy("cust_id", "product_type")
      .agg(sum("sale").alias("total_sales"))

    // Step 3: Categorize customers using WHEN
    val categorizedSales = salesPerCustomer.withColumn(
      "category",
      when(col("total_sales") >= 200, "High")
        .when(col("total_sales") >= 100, "Medium")
        .otherwise("Low")
    )

    // Step 4: Join with customer info
    val finalResult = categorizedSales
      .join(customersOpt, Seq("cust_id"), "left")
      .select("cust_id", "name", "signup_date", "product_type", "total_sales", "category")

    // Show final result
    finalResult.show()

  }

}
