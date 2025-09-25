import org.apache.spark.SparkContext

object ipAddress {
  def main(args: Array[String]): Unit = {

//    val sc =new SparkContext("local[*]","Spark_Program")
//    val readFile = sc.textFile("/Users/lakshmirajendran/Documents/RDD/ip.txt")
//    val flatten = readFile.flatMap(x=> x.split(" "))
//    val map = flatten.map(word=> (word,1))
//    val reducer = map.reduceByKey((x,y)=> x+y)
//    val sort = reducer.sortBy(x => x._2,false)
//    sort.take(2).foreach(println)
////    val result = reducer.collect.foreach(println)
//
//    scala.io.StdIn.readLine("press to exit...")
//
//    sc.stop()

    val sc= new SparkContext("local[*]","Spark_Application")

    val readFile= sc.textFile("/Users/lakshmirajendran/Documents/RDD/ip.txt")
    val flatten = readFile.flatMap(line => line.split(" ")) // take each line and apply split use delimiter as space
    val map = flatten.map(word => (word,1)) // map each word as 1
    val reducer = map.reduceByKey((x,y) => x+y) //keep key as constant , works on value
    val sort =reducer.sortBy(x => x._2,false) // not by ascending order
    sort.take(2).foreach(println) // recuder means collect (or) sortBy means take(n)

    scala.io.StdIn.readLine("press to exit")

    sc.stop()


  }

}
