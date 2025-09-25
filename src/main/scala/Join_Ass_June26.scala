import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object Join_Ass_June26 {

  def main(args: Array[String]): Unit = {


//    val sparkconfig = new SparkConf()
//    sparkconfig.set("spark.app.name","Joins")
//    sparkconfig.set("spark.master","local[*]")


    val spark = SparkSession.builder()
      .appName("Spark_App")
      .master("local[*]")
      .getOrCreate()


//    reader Api

    val product = spark.read
      .format("csv")
      .option("header",true)
      .option("path","/Users/lakshmirajendran/Downloads/Product.csv")
      .load()


    val region = spark.read
      .format("csv")
      .option("header",true)
      .option("path","/Users/lakshmirajendran/Downloads/Region.csv")
      .load()

    import spark.implicits._

//   product.show()

//    3. Read product data from a CSV file,
    //    calculate the sales per region using window aggregation, and


    val condition = product("ID") === region("ID")

    val joinType = "left"

    val jointable = product.join(region,condition,joinType).drop(region("ID"))

    jointable.show()

    val window_region = Window.partitionBy(product.col("Region")).orderBy(col("Amount"))
    val sales = jointable.withColumn("Sales", sum(col("Amount")).over(window_region))

    val dateWindow = Window.partitionBy("ID").orderBy("Date")
      .rowsBetween(Window.unboundedPreceding, Window.currentRow)

    sales.show()

    //
//    val window_region = Window.partitionBy(product.col("Region")).orderBy(col("Amount"))
//
//    val sales = jointable.withColumn("Sales", sum(col("Amounr")).over(window_region)).alias("Total_sale_Region")
//
//    sales.show()
////    handle missing dates with the latest available data. Write the result in ORC format.







  }

}















//
////    Perform a LEFT JOIN on two DataFrames (employees and salaries), group by department, and
////    calculate average salary.
//    //    Apply WHEN condition to determine salary categories and handle null
////    values with COALESCE.
//
//    val employees = List(
//      (1, "John", "Sales"),
//      (2, "Jane", "HR"),
//      (3, "Mark", "Finance"),
//      (4, "Emily", "HR")
//    ).toDF("ID","Name","Dept")
//    val salaries = List(
//      (1, 5000.00, "2024-01-10"),
//      (2, 6000.00, "2024-01-15"),
//      (4, 7000.00, "2024-01-20")
//    ).toDF("ID","Salary","Doj")
//
//    val condition = employees("ID") === salaries("ID")
//
//    val jointype = "left"
//
//    val joinedTable = employees.join(salaries,condition,jointype)  // JoinTable
//
//    val avgSalary = joinedTable.groupBy(col("Dept")).agg(avg(col("Salary")).alias("avg_Salary")) // agg
//
////    val dfWithSalaryFixed = avgSalary.withColumn("avg_Salary", coalesce(col("avg_Salary"), lit(0.0)))
//
//      val dfWithSalaryFixed  = avgSalary.withColumn("avg_Salary",coalesce(col("avg_Salary"),lit("0.0")))
//
//       val salary_category =  dfWithSalaryFixed.withColumn("Salary_Category",
//                                                        when(col("avg_Salary") > 6000, lit("High"))
//                                                        .when(col("avg_Salary").between(5000, 6000),lit("Mid-Range"))
//                                                          .otherwise("Low"))

//    salary_category.show()






