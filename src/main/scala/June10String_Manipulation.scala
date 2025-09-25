import org.apache.spark.{SPARK_BRANCH, SparkConf}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
object June10String_Manipulation {
  def main(args: Array[String]): Unit = {

    val sparkconfig = new SparkConf()
    sparkconfig.set("spark.app.name","Spark-String")
    sparkconfig.set("spark.master","local[*]")

    val sparksession = SparkSession.builder()
      .config(sparkconfig)
      .getOrCreate()

    import sparksession.implicits._


    val df = List(("Hello","Lakshmi")).toDF("Col1","Col2")

//    val base = df.select(base64(col("Col1")).alias("C1Base"),base64(col("Col2")).alias("C2Base"))
//
//    base.select(unbase64(col("C1Base")).cast("string"),unbase64(col("C2Base")).cast("string")).show()

//    df.select(reverse(col("Col1")),reverse(col("Col2"))).show()

//    df.select(lpad(col("Col1"), 20, "*"),rpad(col("Col2"), 20, "*"))
//      .as("Lpad"), rpad(col("Col2"),20,"&").as("Rpad"))

//    df.select(concat(col("Col1"),lit(" "),col("Col2")).alias("Greeting")).show() // using Func:concat()

//    df.select(concat_ws(" ",col("Col1"),col("Col2")).alias("StringC_ws")).show() // using Func:concat_ws()

//    df.select(length(col("Col1")).alias("Length_Col1"),length(col("Col2")).alias("Col2_Length")).show() // using length()

//    df.select(length(rtrim(col("Col1"))).alias("Col1_Trim"),length(rtrim(col("Col2"))).alias("Col2_Trim")).show()

//    df.select(upper(col("Col1")).alias("Col1_Upper"),lower(col("Col2")).alias("Col2_Lower")).show() // using Upper() and Lower()

//  df.select(substring(col("Col1"),2,4).alias("Col1_SubString"),substring(col("Col2"),1,3).alias("Col2_SubString")).show() // using initcap()

//    val df1 = Seq(("abc.dba.ghi")).toDF("col1")

//    df1.select(substring_index(col("Col1"),"b",2).alias("Col1_SubString"),substring_index(col("Col1"),"a",2).alias("Col2_SubString")).show() // using initcap()
//    df1.select(substring_index(col("col1"), ".", 2).as("sub_index")).show() // Up to the second dot


//    val df2 = List(("Hello World"),("Lakshmi Rajendran")).toDF("Col1")
//
//    df2.select(split(col("Col1")," ").alias("Col1_Split")).show(false)

//    val df3 = Seq(("123abc456dfg234de4d52der22")).toDF("col1")
////    df3.select(instr(col("col1"),"456").as("Initial_Position")).show()
//
//    df3.select(translate(col("col1"),"123","ABC"))
//    df3.select(regexp_extract(col("col1"), "([0-9]+)", 1).as("Alphabets")).show(false)
//    df3.select(split(regexp_replace(col("col1"),"([0-9]+)","")," +").as("Regex")).show(false)
//    df3.select(regexp_replace(col("col1"),"([0-9]+)","")).show()

//    df3.select(split(regexp_replace(col("col1"),"([A-Za-z]+)", " ")," +" ).as("Alphabets")).show(false)

    //    df3.select(split(regexp_replace(col("col1"), "[^0-9]", " "), " +").as("all_numbers")).show(false)
    // in Col1 "[^0-9]", " " where i see other than 0 to 9 then Replace with Space
//
//    If you wanted to extract all letter sequences (["abc", "dfg", "de", "d", "der"]),
    //    you’d need to apply more advanced techniques like regexp_replace + split,
    //    because regexp_extract captures only one match per call.

//    val date = List(("2023-10-07", "15:30:00")).toDF("date_str", "time_str")
//
//
//   val date1 =  date.select(to_date(col("date_str")),to_timestamp(col("time_str")))
//
//    date1.printSchema()
//    date1.show()

    val mydate = List(("1985-07-29","2025-06-10")).toDF("BirthDate","Current_Date")

//    mydate.select(add_months(col("Current_Date"),-478).as("MyBirthMonth")).show()
    mydate.select(add_months(col("BirthDate"),478).as("MyBirthMonth")).show()


    //    mydate.select(datediff(col("Current_Date"),col("BirthDate"))).show()
//    mydate.select(round(months_between(current_date(),col("BirthDate"),true))).show()
//    mydate.select(date_sub(col("Current_Date"),14561)).show()

    //    val formattedDf = df.withColumn("date", to_date($"date_str")).withColumn("time", to_timestamp($"time_str"))



  }

}
