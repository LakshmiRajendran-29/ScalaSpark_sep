
  import org.apache.spark.SparkContext
  import org.apache.spark.sql.SparkSession
  import org.apache.spark.sql.functions._

  object Hello {
    def main(args: Array[String]): Unit = {

      val sc = new SparkContext("local[*]", "spark-program")

      val rdd1 = sc.textFile("/Users/lakshmirajendran/Desktop/data.txt")

      val rdd2 = rdd1.flatMap(x =>  x.split(" "))

      val rdd3 = rdd2.map(x => (x, 1))

      val rdd4 = rdd3.reduceByKey(_+_)

      // rdd4.saveAsTextFile("/Users/lakshmirajendran/Desktop/Output1")

      println(s"Number of partitions: ${rdd1.getNumPartitions}")
      println(s"Number of output partitions: ${rdd4.getNumPartitions}")

      rdd4.collect.foreach(println)

       scala.io.StdIn.readInt()

      sc.stop()
    }
  }


