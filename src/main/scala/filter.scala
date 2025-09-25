import org.apache.spark.SparkContext

object filter {
  def main(args: Array[String]): Unit = {
    val sc = new SparkContext("local[*]", "Spark_Filter")

    val readFile = sc.textFile("/Users/lakshmirajendran/Desktop/data.txt")

    println(readFile.getNumPartitions)

    val flatten = readFile.flatMap(x=> x.split(" "))

    val filtered = flatten.filter(_.contains ("This"))

    println(filtered.collect.foreach(println))

    val coalesced = filtered.coalesce(10)

    coalesced.saveAsTextFile("/Users/lakshmirajendran/Documents/RDD/coalesedfilter")

   // val repartitionedDD = coalesced.coalesce(20, shuffle = true)

  }

}
