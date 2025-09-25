import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.apache.spark.sql.expressions.Window


object regex_sep2 {

  def main(arg:Array[String]):Unit = {

    val sparkconf = new SparkConf()
    sparkconf.set("spark.app.name","SparkApp")
    sparkconf.set("spark.master","local[4]")

    val spark = new SparkSession.Builder()
      .config(sparkconf)
      .getOrCreate()



  }
}