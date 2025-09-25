import org.apache.spark.SparkContext

object first {

  def main(args: Array[String]): Unit = {

    val sc = new SparkContext("local[*]","Spark-Lakshmi")

    val rdd1 = sc.textFile("/Users/lakshmirajendran/Desktop/data.txt")

    println(rdd1.getNumPartitions)

    val rdd2 = rdd1.flatMap(x=>x.split(" "))
//    rdd2.collect.foreach(println)

    val rdd3 = rdd2.map(x=> (x,1))
//
    val rdd4 = rdd3.reduceByKey((x,y) => x+y).coalesce(2)
//    println(" no of Partitions " , rdd4.getNumPartitions)
//
    val rdd5 = rdd4.sortBy(x => x._2,false) //to reverse Value becomes Key
//
    rdd5.take(6).foreach(println) //instead of Collect use take(1) like Limit in SQL
//
    scala.io.StdIn.readInt()

    sc.stop()
  }

}
