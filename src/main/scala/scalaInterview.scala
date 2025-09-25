//object scalaInterview {
//  def main(args: Array[String]): Unit = {
//
//    // Scala + Spark Coding Interview Questions with Sample Answers
//
//    // 1. Reverse a string without built-in methods
//    def reverseString(s: String): String = {
//      var result = ""
//      for (i <- s.length - 1 to 0 by -1) {
//        result += s(i)
//      }
//      result
//    }
//
//    // 2. Case class with pattern matching
//    case class Person(name: String, age: Int)
//    val p = Person("John", 30)
//    p match {
//      case Person(name, age) => println(s"Name: $name, Age: $age")
//    }
//
//    // 3. Tail recursion example
//    def factorial(n: Int): Int = {
//      @annotation.tailrec
//      def loop(x: Int, acc: Int): Int = {
//        if (x == 0) acc else loop(x - 1, x * acc)
//      }
//      loop(n, 1)
//    }
//
//    // 4. Word count using Spark RDD
//    val rdd = sc.textFile("file.txt")
//    val wordCounts = rdd.flatMap(_.split(" "))
//      .map(word => (word, 1))
//      .reduceByKey(_ + _)
//    wordCounts.collect()
//
//    // 5. Read CSV and count rows
//    val df = spark.read.option("header", "true").csv("input.csv")
//    println(df.count())
//
//    // 6. Convert RDD to DataFrame
//    case class Employee(id: Int, name: String)
//    val rdd = sc.parallelize(Seq((1, "John"), (2, "Alice")))
//    val df = rdd.map(x => Employee(x._1, x._2)).toDF()
//    df.show()
//
//    // 7. JSON to Parquet with filter
//    val df = spark.read.json("data.json")
//    val filtered = df.filter("age > 25")
//    filtered.write.parquet("output.parquet")
//
//    // 8. Remove duplicates from DataFrame
//    df.dropDuplicates().show()
//
//    // 9. Join and aggregation example
//    val df1 = Seq((1, "HR"), (2, "IT")).toDF("id", "dept")
//    val df2 = Seq((1, 50000), (2, 60000)).toDF("id", "salary")
//    df1.join(df2, "id").groupBy("dept").avg("salary").show()
//
//    // 10. Broadcast join
//    val smallDF = spark.read.json("small.json")
//    val largeDF = spark.read.json("large.json")
//    val result = largeDF.join(broadcast(smallDF), "id")
//    result.show()
//
//    // 11. Window function example
//    import org.apache.spark.sql.expressions.Window
//    import org.apache.spark.sql.functions._
//    val windowSpec = Window.partitionBy("dept").orderBy(desc("salary"))
//    df.withColumn("rank", rank().over(windowSpec)).show()
//
//    // 12. Custom UDF
//    val upperUDF = udf((s: String) => s.toUpperCase)
//    df.withColumn("upper_name", upperUDF(col("name"))).show()
//
//    // 13. Skewed data handling: salting example
//    val salted = df.withColumn("salt", (rand() * 10).cast("int"))
//    val df2Salted = df2.withColumn("salt", expr("id % 10"))
//    salted.join(df2Salted, Seq("id", "salt"))
//
//    // 14. Checkpointing
//    spark.sparkContext.setCheckpointDir("/tmp/checkpoints")
//    val data = sc.parallelize(1 to 1000000)
//    val checkpointed = data.checkpoint()
//
//    // 15. Scenario-based login log processing
//    val logs = spark.read.textFile("log.txt")
//    val logins = logs.filter(line => line.contains("action=login"))
//    val userLoginCounts = logins.map { line =>
//      val userId = line.split(" ")(1).split("=")(1)
//      (userId, 1)
//    }.rdd.reduceByKey(_ + _)
//    userLoginCounts.collect()
//
//  }
//}
