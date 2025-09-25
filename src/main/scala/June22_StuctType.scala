import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.types.{IntegerType, StringType, StructField, StructType}

object June22_StuctType {

  def main(args: Array[String]): Unit = {


    val sparkconf = new SparkConf()
    sparkconf.set("spark.app.name","Spark_Application")
    sparkconf.set("spark.master","local[*]")


    val spark = SparkSession.builder()
      .config(sparkconf)
      .getOrCreate()

    val pgschema = StructType(List(
      StructField("Id",IntegerType,true),
      StructField("Age",IntegerType,true),
      StructField("Salary",IntegerType,true),
      StructField("City",StringType,true),
      StructField("Name",StringType,true)

    ))


//    Read ApI

    val df =spark.read
      .format("csv")
      .option("header",true)
      .option("path","/Users/lakshmirajendran/Downloads/MyFile.csv")
      .schema(pgschema)
      .option("mode","DROPMALFORMED")
      .load()

    df.write
      .format("csv")
      .option("header",true)
      .option("path","/Users/lakshmirajendran/Downloads/June21Scala")
      .option("mode","append")
      .save()





  }

}
