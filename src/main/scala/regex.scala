//import org.apache.spark.SparkConf
//import org.apache.spark.sql.SparkSession
//import org.apache.spark.sql.functions._
//import org.apache.spark.sql.expressions.Window
//
//object regex {
//  def main(args: Array[String]): Unit = {
//    val sparkconf = new SparkConf()
//    sparkconf.set("spark.app.name","regex")
//    sparkconf.set("spark.master","local[*]")
//
//    val spark = new SparkSession.Builder()
//      .config( sparkconf)
//      .getOrCreate()
//    import spark.implicits._
//
//    val df_old = List(("U001","john.doe@gmail.com", "2024-01-01", "2024-03-01"),
//    ("U002" ,"jane.smith@outlook.com" , "2024-02-15" ,"2024-03-10"),
//    ("U003", "alice.jones@yahoo.org","2024-03-1", "2024-03-2")).toDF("ID","email","date1","date2")
//
//    val sample1 = List(
//      ("C001", "+1-415-5551234", "2024-01-10", "WEST"),
//      ("C002", "+44-20-79461234", "2024-02-20", "EAST"),
//      ("C003", "+91-22-23451234", "2024-03-15", "NORTH"),
//      ("C004", "+1-212-3331234", "2024-04-01", "WEST"),
//      ("C005", "+1-415-1234567", "2024-05-05", "WEST"),
//      ("C006", "+91-22-7894561", "2024-06-07", "NORTH")
//    ).toDF("customer_id", "phone_number", "signup_date", "region")
//
//    val withAreaCode = sample1.withColumn("AreaCode",regexp_extract(col("phone_number"),"(^[0-9+]+)",1))
//////
////    val customerCount = withAreaCode.groupBy(col("region")).agg(count(col("customer_id"))).alias("Cust_count")
//
////    val areaCodeRanked = withAreaCode.groupBy(col("AreaCode"),col("region")).agg(count("*")).alias("Area_code_count")
////      .withColumn("Rank",row_number().over(Window.partitionBy("region").orderBy(desc("Area_code_count"))))
////      .filter(col("Rank") === 1).select("region", "area_code").show()
////
//    val grouped = withAreaCode
//      .groupBy("region", "AreaCode")
//      .agg(count("*").alias("Area_code_count"))
//
//    val windowSpec = Window.partitionBy("region").orderBy(desc("Area_code_count"))
//
//    val areaCodeRanked = grouped
//      .withColumn("Rank", row_number().over(windowSpec))
//      .filter(col("Rank") === 1)
//      .select("region", "AreaCode", "Area_code_count")
//
//    areaCodeRanked.show()
//    //    Use regex_extract to extract the country code, area code, and local number from the
////    phone_number column.
////    val df = sample1.withColumn("country_code", regexp_extract(col("phone_number"), "^([0-9+]+)",1 ))
////      .withColumn("region_lower",lower(col("region"))).withColumn("filtercountrycode",not(col("phone_number").startsWith("+1")))
//
////     val df = sample1.filter(!col("phone_number").startsWith("+1")).show()
//
//
////     Convert the region column to lowercase.
//
////     Filter customers whose country code is not +1 (USA).
////     Group by region and calculate:
////      o The count of customers per region.
////      o The most frequent area code within each region.
//
////    val df2 = sample1.withColumn(("cust_count" , groupBy(col("region")).agg(count(col("customer_id")))
////     Drop rows where the phone number is duplicated.
//
//
//    //    val df_dropduplicate = df.dropDuplicates("ID").show()
//////    val dfCleaned =df.withColumn("date1",regexp_replace(col("date1"),"(\\d{4}-\\d{2}?)-(\\d{1})$","$1-0$2"))
//////      .withColumn("date2",regexp_replace(col("date2"),"(\\d{4}-\\d{1})-(\\d{1})$","$1-0$2")).show()
////    val df1 = df.withColumn("date1", regexp_replace(col("date1"), "(\\d{4}-\\d{2}?)-(\\d{1})$", "$1-0$2"))
////      .withColumn("date2", regexp_replace(col("date2"), "(\\d{4}-\\d{2}?)-(\\d{1})$", "$1-0$2"))
////
////    val df2 = df1.withColumn("date1",to_date(col("date1"),"yyyy-MM-dd")).withColumn("date2",to_date(col("date2"),"yyyy-MM-dd"))
////    val data_diff = df2.withColumn("DateDiff",datediff(col("date2"),col("date1")))
////
////    val avg_days = data_diff.agg(round(avg(col("DateDiff")),2).alias("Avg_Days"))
////
////
////
////
//////    df_new.printSchema()
////
////    val domain_name = df.withColumn("DomainName",upper(regexp_extract(col("email"),"@([A-za-z]+)",1))) //gmail
////
////    val group_domain =domain_name.groupBy(col("DomainName")).agg(count("email").alias("No_of_Users"))
////
//////    df1.select(upper(regexp_extract(col("email"),"\\.([A-za-z]+)$",1).alias("DomainName"))).show() //org
//
//
//
////    val df = List("userId=32|time=08:04|event=click|page=home").toDF("name")
//
//
//
////    val df1 = df.withColumn( "extract_domain",regexp_extract(col("name"),"(\\d+\\.\\d+)",1)) //  to print: 123.45
////    val df1 = df.withColumn( "extract_domain",regexp_extract(col("name"),"(^[0-9+]+)",1))
////    val df1 = df.withColumn( "extract_domain",regexp_extract(col("name"),"(#[A-Za-z!]+)",1)) // prints everything inside ()
////    val df1 = df.withColumn( "extract_domain",regexp_extract(col("name"),"\\#([A-Za-z!]+)",1)) // ignore # so used escape
//
//
//
//
//
//
//    //    val df1 =df.withColumn("capture_numbers",regexp_extract(col("name"),"([0-9]+)", 0))
////      .withColumn("capture_alpha",regexp_extract(col("name"),"([A-Za-z]+)",0))
////      .withColumn("Escape_Digits",regexp_replace(col("name"),"([0-9])",""))
////      .withColumn("Escape_Alpha",regexp_replace(col("name"),"([A-Za-z])",""))
////      .withColumn("firstWord",regexp_extract(col("name"),"^([A-Za-z0-9]+)",1))
////      .withColumn("lastWord",regexp_extract(col("name"),"(\\s+.*)$",1) // numbers from Last
//
//
////    df1.show()
//
////    val df1 = df.withColumn("using_Split",split(col("name")," ")(1))
////      .withColumn("using_Split2",split(col("name")," ")(0))
////      .withColumn("using_Split3",split(col("name")," ")(2))
////    df1.show(false)
//
////    val df=Seq("lakshmi786.kr123@gmail.org").toDF("name")
////    val df=Seq(("P001", "A123-456-789", "2024-04-01", "electronics"),
////      ("P002", "B234-567-891", "2024-05-10", "home_appliance"),
////      ("P003", "X345-678-999", "2024-06-15", "furniture"))
////      .toDF("product_id", "product_code", "release_date", "category"
////    )
////    val df1 = df.withColumn("brand_code", split(col("product_code"), "-")(0))
////      .withColumn("category_code", split(col("product_code"), "-")(1))
////      .withColumn("serial_number", split(col("product_code"), "-")(2))
////    df1.show()
////    df.select(regexp_extract(col("name"),"(^[A-Za-z0-9._-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,})",1).as("regex")).show(false)
//
////     val df1 = df.select(regexp_extract(col("name"),"(\\.[a-zA-Z]+)",1).as("regex")) // .kr
////    val df1 = df.select(regexp_extract(col("name"),"\\.([a-zA-Z]+)",1).as("regex")) // kr \\ .*(\.[a-zA-Z0-9]+
//
////    val df1 = df.select(regexp_extract(col("name"), "(\\.[a-zA-Z0-9]+)",1).as("regex")) // kr
//
//   // val df1 = df.select(regexp_replace(col("name"), "(\\D+)","").as("regex")) //786123 only numbers
////    val df1 = df.select(regexp_extract(col("name"), "(^[0-9+]+)", 1).as("regex"))
//
//
//
////    df.select(regexp_extract(col("name"),"(^[A-Za-z0-9._-]+@[A-Za-z0-9.-]+\\.[A-Za-z]{2,})",1).as("regex")).show(false)
//
//
//    val productData = List(
//      ("P001", "A123-456-789", "2024-04-01", "electronics"),
//      ("P002", "B234-567-891", "2024-05-10", "home_appliance"),
//      ("P003", "X345-678-999", "2024-06-15", "lakshmi"),
//      ("P004", "C456-789-123", "2024-07-20", "electronics"),
//      ("P005", "D567-890-456", "2024-08-05", "home_appliance"),
//      ("P006", "E678-901-789", "2024-09-12", "furniture")
//    ).toDF("product_id", "product_code", "release_date", "category")
//
//    //    1.  Split the product_code into three separate columns: brand_code, category_code, and //serial_number.
//
//    val productData2 = productData
//      .withColumn("Brand_code",split(col("product_code"),"-")(0))
//      .withColumn("Category_code",split(col("product_code"),"-")(1))
//      .withColumn("Serial_Number",split(col("product_code"),"-")(2))
//
//    // 2. Convert the category column to title case using initcap.
//
//
//    val productData3 = productData2.withColumn("category", initcap(col("category")))
//
//
//    //3. Filter out products where brand_code starts with "X" and serial_number ends with "99".
//
//    val productData4 = productData3.filter(col("Brand_code").startsWith("X") && col("Serial_Number").endsWith("99"))
//
//    //    4. Group by category_code and calculate:
//    //      The sum of serial numbers per category.
//    //      The count of distinct brand_codes per category.
//
//    val product_sum = productData2.groupBy("category").agg(sum(col("Serial_Number")).alias("Sum_Ser_num"))
//
//    val product_count  = productData2.groupBy("category").agg(count(col("Brand_code")).alias("Brn_code_cunt")).filter(col("Brn_code_cunt") === 1)
//
//    //5.  Drop duplicates based on product_code.
//
//    productData2.dropDuplicates("product_code").show()
//  }
//
//}
