import org.apache.spark.SparkConf
import org.apache.spark.sql.{SaveMode, SparkSession}


object june5 {
  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("Spark-Program")
      .master("local[1]")
      .config("spark.executor.memory", "512m")
      .getOrCreate()

//    println("Job complete. SparkContext will stay alive for 10 minutes to keep Spark UI open.")
//    Thread.sleep(600000)
    val df=spark.read
      .format("csv")
      .option("header",true)
      .option("path","/Users/lakshmirajendran/Downloads/MyFile.csv")  //reader API
      .load()

    println("NO of Partitions",df.rdd.getNumPartitions)

    df.write
      .format("csv") // noop for benchmarking
      .option("header",true)
      .mode(SaveMode.Append)
      .option("path","/Users/lakshmirajendran/Downloads/SparkClass/June5")
      .save()
//
////    df.show(5,false)
//
//    // =====================
//
//    // Reader ApI
//
//    //2nd way of creating Spark Session
//
//    val sparkconf = new SparkConf()
//    sparkconf.set("spark.app.name","spark-program")
//    sparkconf.set("spark.master","local[*]")
//
//    val spark=SparkSession.builder()
//      .config(sparkconf)
//      .getOrCreate()
//
//    // 2nd way of Creating read Mode
////    val ddlSchema = "Name String, Age Int, salary Int, Place String"
//
//    val df=spark.read
//      .option("header",true)
//      .option("inferschema",true)
////      .schema(ddlSchema)
////      .schema(pgschema)
////      .option("mode","PERMISSIVE")
//      .csv("/Users/lakshmirajendran/Downloads/MyFile.csv")
//
//    df.show()
//    df.printSchema()
  }

}
