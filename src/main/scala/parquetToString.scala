import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
//import org.apache.spark.sql.window._

object parquetToString {

//  def main(arg:Array[String]):Unit ={
def main(args: Array[String]): Unit = {


    val sparkconf =new SparkConf()
    sparkconf.set("spark.app,name","Spark-Program")
    sparkconf.set("spark.master","local[*]")

    val spark = SparkSession.builder()
      .config(sparkconf)
      .getOrCreate()

//    val df_map = Map("a"->2 ,"b"-> 2, "c"->4)
//  val df_list = Array(11,13, 20, 12, 32,44, 55,14) // list with value
//
//  val arr = new
//  println(arr.length)



//  val add_new = List (30,34,35,23,23,29)
//  val add_smt =  df_list.filter(_ > 20)
//  println(add_smt)

//    val my_list = add_smt.toSet.toList
//  val list_arry = my_list.toArray
//  println(list_arry.mkString(","))

//  val list_range = List.range(1,10,2)
//  println(s"$list_range")
//  val myhead = df_list.tail
//  println(s"$myhead")
//  val empty_list = Nil // to create a empty List
//  val list_fill = List.fill(5)(1,"Lakshmi")
//    println(s"List using fill $list_fill")



//   println(df.keys)
//  println(df.values)
//  println(s"the ${df.values}")
//
//  for (i <- df.keys){
//    println(i)


  }


}
