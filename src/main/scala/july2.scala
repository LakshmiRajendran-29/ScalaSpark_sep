import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
object july2 {
  def main(args: Array[String]): Unit = {

   val sparkconfig = new SparkConf()
   sparkconfig.set("spark.app.name","Spark-App")
    sparkconfig.set("spark.master","local[*]")

    val spark = SparkSession.builder()
      .config(sparkconfig)
      .getOrCreate()

    import spark.implicits._

//    reader API

    val df = spark.read
      .format("csv")
      .option("header",true)
      .option("path","/Users/lakshmirajendran/Documents/Info2.csv")
      .load()


    val df1 = spark.read
      .format("csv")
      .option("header",true)
      .option("path","/Users/lakshmirajendran/Documents/info.csv")
      .load()


    val df3 = df.join(df1,df("ID") === df1("ID"),"full_outer")
      df3.show()



  }
}
