import org.apache.spark.SparkContext

val sc = new SparkContext("local[*]", "Spark_Filter")

val rdd1 = sc.textFile("/Users/lakshmirajendran/Desktop/data.txt")

println(rdd1.getNumPartitions)

val rdd2 = rdd1.flatMap(x=> x.split(" "))

val rdd3 = rdd2.filter(_.contains ("This"))

println(rdd3.collect.foreach(println))

//val rdd4 = rdd3.coalesce(10)

