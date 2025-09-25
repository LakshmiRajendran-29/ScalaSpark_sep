import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._


object test11 {


    def cleanData(df: DataFrame): DataFrame = {
      df.withColumn("name_cleaned", initcap(col("name")))
        .filter(col("age").isNotNull && col("age") > 18)

    }

    def main(args:Array[String]):Unit={

      val spark=SparkSession.builder()
        .appName("spark-program")
        .master("local[*]")
        .getOrCreate()

      import spark.implicits._
      val df=List(("john",56),("vinay",67)).toDF("name","age")
      cleanData(df).show()

    }


}
