import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}

object june6 {

  // Creating first way of Spark Session
  def main(args: Array[String]): Unit = {
//    val spark = SparkSession.builder()
//      .appName("Spark-Program")
//      .master("local[*]")
//      .getOrCreate()

    // First way of Reader API

//    val df = spark.read
//      .format("csv")
//      .option("header",true)
//      .option("path","/Users/lakshmirajendran/Downloads/MyFile.csv")
//      .load()
//
//    df.show(40,false)


    val sparkconf = new SparkConf()
      sparkconf.set("spark.app.name","Spark-Program")
      sparkconf.set("spark.master","local[*]")

    val ss = SparkSession.builder()
      .config(sparkconf)
      .getOrCreate()

//    val df = ss.read.option("header",true).csv("/Users/lakshmirajendran/Downloads/MyFile.csv")

    //ddlschema is a Explicit Schema of First Type
    val ddlschema = "Name String, Age Int, Salary Int,Place String  "
    //programatic schema Pg is a Explicit Schema of Second Type

    val pgschema = StructType(List(

      StructField("Name",StringType),
      StructField("Age",IntegerType),
      StructField("Salary",IntegerType),
      StructField("Place",StringType)
    ))


    val df = ss.read
      .format("csv")
      .option("header",true)
//      .option("inferSchema",true)
      .schema(pgschema)
      .option("mode","DROPMALFORMED")
      .option("path","/Users/lakshmirajendran/Downloads/MyFile.csv")
      .load()

    df.show(40,false)
    df.printSchema()


//    df.write
//      .format("csv")
//      .option("header",true)
//      .option("path","/Users/lakshmirajendran/Downloads/June6PySpark/Spark")
//      .save()

  }

}
