import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.{StructField, StructType,StringType, IntegerType}

object MyJoinPractice {

  def main(args: Array[String]): Unit = {

    val sparkconf = new SparkConf()
    sparkconf.set("spark.app.name","Spark_App")
    sparkconf.set("spark.master","local[*]")

    val spark = SparkSession.builder()
      .config(sparkconf)
      .getOrCreate()

import spark.implicits._


    val pgschema = StructType(List(
      StructField("ID",IntegerType,true),
      StructField("Name",StringType,true)
    ))

//ReaderAPI

    val df1 = spark.read
      .format("csv")
      .option("header",true)
      .schema(pgschema)
      .option("path","/Users/lakshmirajendran/Documents/Stud_Rec.csv")
      .load()
   import spark.implicits._

    val df2 = spark.read
      .format("csv")
      .option("header",true)
      .option("path","/Users/lakshmirajendran/Documents/info.csv")
      .load()
    val df3 = spark.read
      .format("csv")
      .option("header",true)
      .option("path","/Users/lakshmirajendran/Documents/info2.csv")
      .load()

    val condition = df1("ID") === df2("ID")
    val condition2 = df1("ID") === df3("ID")
    val joinType = "leftanti"
    val joinType2 = "left"

    df1.join(df2,condition,joinType)
    df1.join(df2,condition,joinType2).join(df3,condition2,joinType2).drop(df2("ID")).drop(df3("ID"))

    val customer = List((1, "karthik", Some("2023-01-15")),
                        (2, "Mohan", Some("2023-02-10")),
                        (3, "Vinay", None )).toDF("cust_id", "cust_name", "join_date")


   val orders = List(
            (1, "electronics", Some(300.50), "2023-01-20"),
            (1, "clothing", None, "2023-01-25"),
            (2, "groceries", Some(120.00), "2023-02-15"),
            (3, "clothing", Some(50.00), "2023-02-20")).toDF("cust_id", "order_type", "sales", "order_date")

//Calculate total sales per customer and categorize them based on total sales (High, Medium,
    //Low). Handle null sales and join with customer info.

    val CO_condition = customer("cust_id") === orders("cust_id")
      val jointype = "left"

    val Total_Sales2 = customer.join(orders,CO_condition,jointype).drop(orders("cust_id"))

    val Total_Sales1 = Total_Sales2
          .groupBy(col("cust_id"))
          .agg(sum(col("sales")).alias("Total_Sales"))
          .withColumn("Sales_Category", when (col("Total_Sales") >= 200,"High")
                               .when(col("Total_Sales").between(100,200),"Medium")
                                .otherwise("low"))





    val customers = List((1, "karthik", Some("2023-01-15")),
      (2, "Mohan", Some("2023-02-10")),
      (3, "Vinay", None )).toDF("ID", "cust_name", "join_date")

    val orders1 = List(
      (1, "electronics", Some(300.50), "2023-01-20"),
      (1, "clothing", None, "2023-01-25"),
      (1, "clothing", None, "2023-02-25"),
      (1, "clothing", None, "2023-03-25"),
      (2, "groceries", Some(120.00), "2023-02-15"),
      (3, "clothing", Some(50.00), "2023-02-20")).toDF("ID", "order_type", "Amount", "order_date")

    val jcond = orders1("ID") === customers("ID")

    val jointype2 = "left"

val res =  customers.join(orders1,jcond,jointype2).drop(orders1("ID"))

    val result = res.groupBy(col("ID")).agg(count(col("ID")).alias("Total_Order"))

    result


  customers.createOrReplaceTempView("Customers")
      orders1.createTempView("Orders")
      spark.sql(
        """

           WITH joined_data AS (
          SELECT
              c.ID,
              c.cust_name,
              c.join_date,
              o.order_type,
              o.Amount,
              o.order_date,
              o.ID as OrderID
          FROM Customers c
          LEFT JOIN Orders o
          ON c.ID = o.ID
          )

          SELECT
                ID,
                COUNT(OrderID)
          FROM joined_data
          GROUP BY ID

          """).show()

    //    Count number of orders placed by each customer per order type.




  }

}
