import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}

import scala.List


object june21StructType {

  def main(args: Array[String]): Unit = {

    val sparkConf = new SparkConf()
    sparkConf.set("spark.app.name","test-app")
    sparkConf.set("spark.master","local[*]")


    val spark = SparkSession.builder()
      .config(sparkConf)
      .getOrCreate()

    val PGschema = StructType(List(
      StructField ("Id",IntegerType,true),StructField("Age",IntegerType,true), StructField("Salary",IntegerType,true),
      StructField("City",StringType,true), StructField("Name",StringType,true)

    ))

    val df = spark.read
      .format("csv")
      .option("header",true)
      .schema(PGschema)
      .option("mode","DROPMALFORMED") //must be caps , can be PERMISSIVE , FAILFAST
      .option("path","/Users/lakshmirajendran/Downloads/MyFile.csv")
      .load()
    //  .option("InferSchema",true)

    df.show(df.count().toInt, false) // to display all rows from the file
    df.printSchema()
  }

}
