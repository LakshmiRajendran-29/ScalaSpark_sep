import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._

object June14_2_Classwork {
  def main(args: Array[String]): Unit = {


        val sparkconf =new SparkConf()
        sparkconf.set("spark.app.name","Spark-DateTime")
        sparkconf.set("spark.master","local[*]")

        val spark = SparkSession.builder()
          .config(sparkconf)
          .getOrCreate()

        import spark.implicits._

//    val data2 = List(
//    (1, "karthik", 1000),
//    (2, "mohan", 2000),
//    (3, "vinay", 1500),
//    (4, "deva", 3000)
//    ).toDF("id", "name", "salary")
//
////    val filteredDF = data2.filter(col("salary")>1500)
//
//    val windowSpec = Window.orderBy("Id")
//    val resDf = data2.filter(col("salary")>1500).
//                withColumn("prev_salary",lag(col("salary"),1).over(windowSpec)).
//                withColumn("next_salary",lead(col("salary"),1).over(windowSpec))
//
//    resDf.show()


    val purchaseData = List (
                        ("Customer1","Product1", 200),
                        ("Customer1","Product1", 120),
                        ("Customer2","Product2", 100),
                        ("Customer1","Product2", 200),
                        ("Customer2","Product1", 300),
                        ("Customer3","Product3", 820),
                        ("Customer4","Product4", 120),
                        ("Customer4","Product3", 820),
                        ("Customer3","Product4", 120)
    ).toDF("CustomerID","ProductNo","Amount")

//    val windowsSpec = Window.partitionBy(col("CustomerID")).orderBy(col("Amount").desc)



    purchaseData.groupBy(col("CustomerID")).agg(countDistinct(col("ProductNo")),
      sum(col("Amount")),count(col("CustomerID")))


    val purchaseData1 = List (
      ("Customer1","Product1", 200),
      ("Customer1","Product1", 120),
      ("Customer2","Product2", 100),
      ("Customer1","Product2", 200),
      ("Customer2","Product1", 300),
      ("Customer3","Product3", 820),
      ("Customer4","Product4", 120),
      ("Customer4","Product3", 820),
      ("Customer1","Product1", 200),
      ("Customer1","Product1", 120),
      ("Customer2","Product2", 100),
      ("Customer1","Product2", 200),
      ("Customer2","Product1", 300),
      ("Customer3","Product3", 820),
      ("Customer4","Product4", 120),
      ("Customer4","Product3", 820),
      ("Customer1","Product1", 200),
      ("Customer1","Product1", 120),
      ("Customer2","Product2", 100),
      ("Customer1","Product2", 200),
      ("Customer2","Product1", 300),
      ("Customer3","Product3", 820),
      ("Customer4","Product4", 120),
      ("Customer4","Product3", 820),
      ("Customer3","Product4", 120)
    ).toDF("CustomerID","ProductNo","Amount")

    val windowsSpec = Window.partitionBy(col("ProductNo")).orderBy(col("Amount"))
//      .rowsBetween(Window.unboundedPreceding, Window.currentRow)

    purchaseData1.withColumn("Total_Sales",sum(col("Amount")).over(windowsSpec) ).show()
  }

}
