import org.apache.spark.SparkContext

object tryCSV {
  def main(args: Array[String]): Unit = {
    val sc = new SparkContext("local[*]", "spark-program")

    val rdd1 = sc.textFile("/Users/lakshmirajendran/Downloads/MyFile.csv")
    val rdd2 = rdd1.flatMap(x =>  x.split(","))
    val rdd3 = rdd2.map(x => (x, 1))
    rdd3.collect.foreach(println)


//
//
//
//    val rdd4 = rdd3.reduceByKey(_+_)

  }

}
