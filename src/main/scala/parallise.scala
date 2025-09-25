import org.apache.spark.SparkContext

object parallise {

  def main(args: Array[String]): Unit = {
    val list = List(20,20,80,20,50,60,70,80,70)

    val sc = new SparkContext("local[*]", "Spark=Program")

    val rdd =sc.parallelize(list)

    val sum = rdd.reduce(_+_).toDouble

    val count = rdd.count()

    val avg = sum/count

    println(s"The Avgerage is :$avg")

    val find_mean = rdd.mean()

    println(find_mean)




//    val sc = new SparkContext("local[*]","Sprak-Program")
//
//    val rdd = sc.parallelize(list)
//
//    val sum = rdd.reduce((x,y)=> x+y)
//
//    val countValue = rdd.count().toDouble
//
//    val avg = sum/countValue
//
//    scala.io.StdIn.readInt()
//
//    println("The Average value of the List is:  ", avg)
//
//    println("Finding Average Value using inBuilt Function Mean: ", rdd.mean())
//
//
//


//    val countValue = rdd.count()
//
//    val avg = sum/countValue

//    println("What is inside Avg RDD" ,avg )



  }
}
