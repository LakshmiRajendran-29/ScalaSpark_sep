import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types._
import org.apache.spark.sql.functions._


object aug5 {

  def main(args: Array[String]): Unit = {

    val sparkconfig = new SparkConf()
      .set("spark.app.name","SparkProgram")
      .set("spark.master","local[*]")

    val spark = SparkSession.builder()
      .config(sparkconfig)
      .getOrCreate()

    import spark.implicits._


    val pgschema = StructType(List(
      StructField("Id",IntegerType,true),
      StructField("Age",StringType,true),
      StructField("Salary",IntegerType,true) ,
      StructField("City",StringType,true),
      StructField("Name",StringType,true)))

    val df = spark.read
      .format("CSV")
      .option("header",true)
      .option("mode","DROPMALFORMED")
      .schema(pgschema)
      .option("path","/Users/lakshmirajendran/Downloads/MyFile.csv")
      .load()


    df.write
      .format("csv")
      .option("header",true)
      .option("path","/Users/lakshmirajendran/Downloads/Aug5th")
      .save()

  }
}



















//import org.apache.spark.SparkConf
//import org.apache.spark.sql.SparkSession
//import org.apache.spark.sql.types._
//import org.apache.spark.sql.functions._
//
//
//import org.apache.spark.sql.functions._
//
//object aug5 {
//  def main(args: Array[String]): Unit = {
//
//    val sparkconfig = new SparkConf()
//    sparkconfig.set("spark.app.name","Spark Program")
//    sparkconfig.set("spark.master","local[*]")
//
//
//
//
//    val spark = SparkSession.builder()
//        .config(sparkconfig)
//        .getOrCreate()
//
//    val pgschema = StructType(List(
//      StructField("Id",IntegerType, true),
//      StructField("Age",StringType,true),
//      StructField("Salary",IntegerType,true),
//      StructField("City",StringType,true),
//      StructField("Name",StringType,true),
//    ))
//
//    import spark.implicits._
//
//
//    val df = spark.read
//      .format("csv")
//      .option("header",true)
//      .option("mode","DROPMALFORMED")
//      .schema(pgschema)
//      .load("path","/Users/lakshmirajendran/Downloads/MyFile.csv")
//
//    df.write
//      .format("csv")
//      .option("header",true)
//      .option("path","/Users/lakshmirajendran/Downloads/Aug5Scala")
//      .option("mode","append")
//      .save()
//
//  }
//}