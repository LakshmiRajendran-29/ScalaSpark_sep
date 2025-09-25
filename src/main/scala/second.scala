import org.apache.spark.SparkContext

object second {
  def main(args: Array[String]): Unit = {

    val sc=new SparkContext("local[*]","Spark-app")

    val rdd = sc.parallelize(Seq(10,20,30,40))

    val result = rdd.map(x =>x*2)

    result.collect().foreach(println)
    val rdd1 = sc.textFile("/Users/lakshmirajendran/Desktop/data.txt")
//
//    println("total no of partitions" , rdd1.getNumPartitions)

//    val rdd2 = rdd1.flatMap(x => x.split(" "))
//
//    val rdd3 = rdd2.map(x=>(x,1))
//
//    val rdd4 = rdd3.reduceByKey((x,y) => x+y)
//
//    val rdd5 = rdd4.sortBy(x=>x._2,false)
//
//    scala.io.StdIn.readInt()
//
//    rdd5.collect().foreach(println)
  }

}
