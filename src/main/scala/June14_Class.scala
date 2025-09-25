import org.apache.spark.SparkConf
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

// SPARK SQL
object June14_Class {
  def main(args: Array[String]): Unit = {

    val sparkconf = new SparkConf()
    sparkconf.set("spark.app.name", "Spark-DateTime")
    sparkconf.set("spark.master", "local[*]")

    val spark = SparkSession.builder()
      .config(sparkconf)
      .getOrCreate()

    val input = args(0)
    val output = args(1)

    val df_a= spark.read
      .format("csv")
      .option("header",true)
      .option("path",input)
      .load()

    df_a.write
      .format("csv")
      .option("header", true)
      .mode("append") // or "append", "ignore", "errorifexists"
      .option("path", output)
      .save()


//    def filterBySalary(df:DataFrame):DataFrame={
//
//      df_a.filter(col("salary")>4000)
//
//    }
//
//    filterBySalary(df_a).show()



    import spark.implicits._

    val ratingData = Seq(
      ("User1", "Movie1", 4.5),
      ("User1", "Movie2", 3.5),
      ("User1", "Movie3", 2.5),
      ("User1", "Movie4", 4.0),
      ("User1", "Movie5", 3.0),
      ("User1", "Movie6", 4.5),
      ("User2", "Movie1", 3.0),
      ("User2", "Movie2", 4.0),
      ("User2", "Movie3", 4.5),
      ("User2", "Movie4", 3.5),
      ("User2", "Movie5", 4.0),
      ("User2", "Movie6", 3.5)
    ).toDF("User", "Movie", "Rating")


    val window=Window.partitionBy(col("User"))
      .orderBy(col("Movie")).rowsBetween(0,2)

    val df2=ratingData.select(col("User"),col("Movie"),col("Rating"),round(avg(col("Rating")).over(window),1).alias("Avg_Rating"))

//    df2.show()

//
//    val orders = List(
//      (1, "2023-03-01", "Delivered"),
//      (2, "2023-04-10", "Pending"),
//      (3, "2023-05-15", "Delivered"),
//      (4, "2023-06-01", "Delivered")
//    ).toDF("id","Order_Date","Order_Status")
//
//    val feedback = List(
//      (1, "2023-03-05", 5),
//      (2, "2023-04-15", null),
//      (3, "2023-05-20", 4),
//      (4, "2023-06-05", 3)
//    ).toDF("id","Delivery_Date","Rating")
//
//    val condition = orders(col("id")) === feedback(col("id"))
//
//    val join = "leftjoin"




//    1.	Calculate the
    ////    a.	 total sales per customer for different order types and
    ////      b.	apply WHEN to categorize customers based on sales amount (High/Medium/Low).
    ////      c.	Handle nulls for missing sales and
    ////    d.	join with customer info.


    val customers = List(
      (1, "karthik", "2023-01-15"),
      (2, "Mohan", "2023-02-10"),
      (3, "Vinay", null)
    ).toDF("Cus_id","Cus_Name","Order_date")

    val orders1 = List(
      (1, "electronics", 300.50, "2023-01-20"),
      (1, "clothing", null, "2023-01-25"),
      (2, "groceries", 120.00, "2023-02-15"),
      (3, "clothing", 50.00, "2023-02-20")
    ).toDF("Cus_id","Amount","Delivery_Date")

//    val customers = customers.

    val joined = customers.join(orders1,"Cus_id")
      joined.show()

















    //    val ratingsData = List(
//      ("User1", "Movie1", 4.5),
//      ("User2", "Movie1", 3.5),
//      ("User3", "Movie2", 2.5),
//      ("User4", "Movie2", 3.0),
//      ("User1", "Movie3", 5.0),
//      ("User2", "Movie3", 4.0)
//    ).toDF("User", "Movie", "Rating")
//
//    ratingsData.createOrReplaceTempView("AnyName_C")
//    //Finding the average rating for each movie and the total number of ratings for each movie.
////
//    spark.sql(
//      """
//         SELECT Movie,
//         AVG(Rating) AS Avg_Rating,
//         COUNT(Rating) As Total_Rating
//         FROM AnyName_C
//         GROUP BY Movie
//
//        """)
//
//
//    //= ====

//    val weatherData = List(
//      ("City1", "2022-01-01", 10.0),
//      ("City1", "2022-01-02", 8.5),
//      ("City1", "2022-01-03", 12.3),
//      ("City2", "2022-01-01", 15.2),
//      ("City2", "2022-01-02", 14.1),
//      ("City2", "2022-01-03", 16.8)
//    ).toDF("City", "Date", "Temperature")


  }
}
