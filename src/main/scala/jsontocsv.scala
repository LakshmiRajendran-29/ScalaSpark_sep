import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession

object jsontocsv  {

  def main(args: Array[String]): Unit = {

    val sparkconfig = new SparkConf()
    sparkconfig.set("Spark.app.name","jsontocsv")
    sparkconfig.set("spark.master","local[*]")

    val spark =new SparkSession.Builder()
      .config(sparkconfig)
      .getOrCreate()


//    import spark.implicit_

    val df = spark.read
      .option("mode", "PERMISSIVE")
      .option("columnNameOfCorruptRecord", "_corrupt_record")
      .option("multiline", "true")
      .json("path","/Users/lakshmirajendran/Downloads/sample.json")
      .cache()

    df.show(false)//    input1.write
//      .option("header","true")
//      .option("mode","append")
//      .csv("/Users/lakshmirajendran/Downloads/jsonfile")


  }

}
