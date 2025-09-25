import org.apache.spark.SparkContext

object ClassExcersice {

  def main(args: Array[String]): Unit = {

    val sc = new SparkContext("local[*]","Spark-Program")

     //val data = Array("Apple","Banana","Grape","Apple","GreenApple")

    val data2 = Array(5,6,7,8,9)

    // val rdd1 = sc.parallelize(data)
     val rdd2 = sc.parallelize(data2)
    val rdd3 = rdd2.fold(0)(_+_)

     println("Count value is ", rdd3)

  //  rdd3.collect.foreach(println)

  }

}
