import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object combinationAss {
  def main(args: Array[String]): Unit = {


      val sparkconf =new SparkConf()
      sparkconf.set("spark.app.name","Spark-DateTime")
      sparkconf.set("spark.master","local[*]")

      val spark = SparkSession.builder()
        .config(sparkconf)
        .getOrCreate()

      import spark.implicits._
    // ============= Question 1: SCALA Spark===========
    val data = List(
      ("Karthik", "karthik@gmail.com", "2023-12-12", "Data Engineer", 85000),
      ("Veer", "veer@yahoo.com", "2022-11-01", "Business Analyst", 65000),
      ("Veena", "veena@company.org", "2024-06-15", "Data Scientist", 105000),
      ("Vinay", "vinay@gmail.com", "2025-01-11", "Intern", 25000),
      ("Vijay", "vijay@hotmail.com", "2020-05-22", "Senior Manager", 125000)).
      toDF("name", "email", "join_date", "designation", "salary")

    val data_date = data.withColumn("join_date",to_date(col("join_date"),"yyyy-MM-dd"))

    data_date.select(
      col("name"),
      col("join_date"),
      col("designation"),
      col("email"),
      lower(split(col("email"),"@") (1)).alias("Split"),
      when(round(months_between(current_date(), col("join_date"))/12) <  1 , "New").
        when(round(months_between(current_date(), col("join_date"))/12).between(1,3) , "Experienced").
        when(round(months_between(current_date(), col("join_date"))/12) >=  3 , "VETERAN").
        otherwise("NA").alias(" experience_years"),
      when(col("salary") < 50000,lit("Low")).
        when(col("salary").between(50000,100000),"Medium").otherwise("High").alias("salary_band"),
        when(split(col("email"),"@")(1).contains("company.org"),"Yes").otherwise("No").alias("is_internal"),
      col("salary").alias("current_salary")
    )

    // ======= Question 1 : Spark SQL ====

    data_date.createOrReplaceTempView("AnyName_gmailuser")

    spark.sql("""
  SELECT *,
  ROUND(months_between(current_date(), join_date)/12) as A,
  CASE
    WHEN ROUND(months_between(current_date(), join_date)/12) <  1 THEN "New"
        WHEN ROUND(months_between(current_date(), join_date)/12) BETWEEN 1 AND 3 THEN "Experienced"
        WHEN ROUND(months_between(current_date(), join_date)/12)  >=  3 THEN "VETERAN"
        ELSE "NA"
        END AS Experience_Years,
  CASE
    WHEN salary < 50000 THEN 'LOW'
    WHEN salary BETWEEN 50000 AND 100000 THEN 'MEDIUM'
    ELSE 'High'
    END AS Salary_Range,
  CASE
    WHEN email LIKE '%@company%' THEN 'Yes'
    ELSE 'No'
    END AS is_internal
  FROM AnyName_gmailuser

""")

    //============= Question 2: SCALA Spark===========

    data_date.select(
      col("name"),
      col("join_date"),
      col("designation").as("Job_Title"),
      col("email"),
      col("salary"),
      when(col("salary") > 80000 and months_between(current_date(),to_date(col("join_date")/12 ,"yyyy-MM-dd")) > 2 , "Yes").
        otherwise("No").alias("bonus_eligible"),
      year(col("join_date")).alias("Joined_YEAR"),
      month(col("join_date")).alias("Joined_Month"),
      upper(col("name")).alias("Name_Upper"),
      when(month(col("join_date")) === month(current_date()),lit("Yes")).otherwise("No").alias("anniversary_month")
    )
    // ======= Q2 Spark SQL ====

data_date.createOrReplaceTempView("AnyName_el")
spark.sql("""
  SELECT *,
    CASE
      WHEN (salary > 80000) AND (ROUND(months_between(current_date(), join_date) / 12) > 2) THEN 'YES'
      ELSE 'No'
    END AS bonus_eligible,
    YEAR(join_date) AS Join_YEAR,
    MONTH(join_date) AS Join_Month,
    UPPER(name) AS upper_case
  FROM AnyName_el
""")

    //============= Q3 SCALA Spark===========
    data_date.select(
      col("name"),
      col("join_date"),
      col("designation").as("Job_Title"),
      col("email"),
      col("salary"),
      when(col("designation") === "Senior" &&  col("salary") > 100000 , "Leadership").
        when(col("designation") === "Intern", "Fresher").
        otherwise("Staff").alias("employee_flag"),
      when(dayofweek(col("join_date")).isin(2,3,4,5,6),"WeekDay").otherwise("WeekEnd").alias("Joined_Week"),
      round(col("salary")/100000,2).alias("salary_lakhs"),
      initcap(col("name")).alias("name_initial"),
      when(col("email").contains("gmail"),"Yes").otherwise("No").alias(" is_gmail_user")
    )

    // ======= Spark SQL ====

data_date.createOrReplaceTempView("AnyName_3")
    spark.sql("""
  SELECT * FROM AnyName_3
""")


  //============= SCALA Spark===========
    data_date.select(
      col("name"),
      concat(lower(col("name")),lit("_"),regexp_extract(col("email"),"@(\\w+)",1)).alias("username"),
      concat(lower(col("name")),lit("_"),regexp_extract(col("email"),"@([^.]+)",1)).alias("username1"),
      col("join_date").as("joining_date"),
      col("designation").as("Job_Title"),
      col("email"),
      col("salary"),
      when(round(months_between(current_date(),to_date(col("join_date"),"yyyy-MM-dd"))) / 12 < 1,"Junior").
        when((round(months_between(current_date(),to_date(col("join_date"),"yyyy-MM-dd"))) / 12).between(1,3),"Mid-Level").
        when((round(months_between(current_date(),to_date(col("join_date"),"yyyy-MM-dd"))) / 12) >=3,"Senior-Level").
        otherwise("NA").alias("Exp_Level"),
      when(col("email").contains("@") && col("email").endsWith(".com"),"Yes").otherwise("No").alias("Valid_Email"),
      trim(col("email")).alias("TrimmedEmail"),
      length(trim(col("email"))).as("Trimmed"),
      length(col("email")).alias("Nontrimed")
    )

    // ======= Q4 Spark SQL ====

    data_date.createOrReplaceTempView("AnyName_ss")

    spark.sql("""
    SELECT
        CONCAT(LOWER(name), '_', regexp_extract(email, '@(\\w+)', 1)) AS username,
        CONCAT(LOWER(name), '_', regexp_extract(email, '@([^.]+)', 1)) AS username1,
        join_date AS joining_date,
        designation AS Job_Title,
        email,salary,
        CASE
            WHEN ROUND(months_between(current_date(),join_date))/12 < 1 THEN "Junior"
            WHEN ROUND(months_between(current_date(),join_date))/12 BETWEEN 1 AND 3 THEN "Experienced"
            ELSE "Senior-Level"
        END AS Exp_level,
        TRIM(email) AS TrimmedEmail,
      length(trim(email)) AS Trimmed,
      length(email) AS Nontrimmed
    FROM AnyName_ss
""").show()


    //============= Q 5 SCALA Spark===========
    data_date.select(
      col("email"),
      regexp_extract(col("email"),"@([^.]+)",1).alias("domain_slug"),
      quarter(col("join_date")).as("Quarter_No"),
      datediff(current_date(),to_date(col("join_date"))).as("Noof"),
      when(datediff(current_date(),to_date(col("join_date"))) <= 365, "Active").otherwise("Inactive").alias("active_flag"),
      initcap(col("designation")).as("Job_Title"),
      col("email").as("email_address")
    )
    // ======= Spark SQL ====

    data_date.createOrReplaceTempView("AnyName_5")

    spark.sql("""
  SELECT * FROM AnyName_5
""")





    //=============Q6  SCALA Spark===========
    data_date.select(
      col("designation").as("designation_title"),
      concat(lower(substring(col("name"),1,3)),year(col("join_date"))).as("login_id"),
      round(months_between(current_date(),to_date(col("join_date"),"yyyy-MM-dd"))).alias("service_months"),
      when(col("email").contains("company"),"Corporate").otherwise("Public").alias("email_type")
    )

    // ======= Spark SQL ====

    data_date.createOrReplaceTempView("AnyName_6")

    spark.sql("""
  SELECT * FROM AnyName_6
""")


    //=============Q7 SCALA Spark===========
    data_date.select(
      when((round(months_between(current_date(),to_date(col("join_date"),"yyyy-MM-dd")))/12 > 4) &&  col("salary") < 60000, "High").
        when(round(months_between(current_date(),to_date(col("join_date"),"yyyy-MM-dd")))/12 < 2, "Low").
        otherwise("Medium").alias("attrition_risk"),
      lower(trim(col("email"))).alias("Stand_Email"),
      when(col("designation").startsWith("Senior"),"L3").otherwise("L2").alias("role_band")
    )

    // ======= Spark SQL ====

    data_date.createOrReplaceTempView("AnyName_7")

    spark.sql("""
  SELECT * FROM AnyName_7
""")

    //============= Q8 SCALA Spark===========

    data_date.select(
      col("name"),
      col("join_date"),
      col("email"),
      when(year(col("join_date")) < 2022,"Old Batch").
        when(year(col("join_date")).between(2022,2023),"Mid Batch").
        when(year(col("join_date")) > 2023,"Old Batch").
        otherwise("NA").alias("join_cohort"),
      when(lower(col("email")).contains(lower(col("name"))),"Matched").otherwise("UnMatched").alias("brand_matched_email")
    )

    // ======= Spark SQL ====

    data_date.createOrReplaceTempView("AnyName_8")

    spark.sql("""
  SELECT * FROM AnyName_8
""")

    //============= Q9 SCALA Spark===========

    data_date.select(
      col("name"),
      col("join_date"),
      date_format(to_date(col("join_date"),"yyyy-MM-dd"),"EEEE").alias("Join_Day"),
      when(date_format(to_date(col("join_date"),"yyyy-MM-dd"),"EEEE").isin("Saturday","Sunday"),"WeekEndJoin" ).
        otherwise("WeekDayJoin").alias("weekend_joiner"),
      col("email"),
      when(col("email").rlike("gmail|yahoo|hotmail"), "PopularDomain").otherwise("NOTPopular").alias("Domain"),
      when(round(months_between(current_date(), col("join_date"))/12) <  1 , "Fresher").
        when(round(months_between(current_date(), col("join_date"))/12).between(1,3) , "Stable").
        when(round(months_between(current_date(), col("join_date"))/12) >=  3 , "Long-Term").
        otherwise("NA").alias("tenure")
    )
    // ======= Spark SQL ====

    data_date.createOrReplaceTempView("AnyName_9")

    spark.sql("""
  SELECT * FROM AnyName_9
""")


    //============= Q10 SCALA Spark===========

    data_date.select(
      col("name"),
      col("email"),
      when(round(months_between(current_date(), col("join_date"))) <= 6 , "H1").otherwise("H2").alias("join_half"),
      regexp_extract(col("email"),"@([^.]+)",1).alias("Email_Provider"),
      when(col("salary")>100000 && round(months_between(current_date(),to_date(col("join_date"),"yyyy-MM-dd")))/12 < 2,"Yes" )
        .otherwise("No").alias("overpaid_flag")
    )

    // ======= Spark SQL ====

    data_date.createOrReplaceTempView("AnyName_10")

    spark.sql("""
  SELECT * FROM AnyName_10
""")
    //============= Q11 SCALA Spark===========

    data_date.withColumn("Seniority-Level",
       when(col("designation").contains("Senior"),10).otherwise(0)
            +
         when(round(months_between(current_date(), col("join_date")))/12 > 2, 5).otherwise(0)
            +
         when(col("salary")> 90000, 5).otherwise(0))
      .select(
      col("name"),
      col("email"),
      col("Seniority-Level"),
        when(regexp_extract(col("email"),"@([^.]+)",1).contains("gmail"),"GamilUser").
          otherwise("NOt Gmail User").alias("DomainProvider"),
        when(col("Seniority-Level") >= 20, "Gold").
          when(col("Seniority-Level") >= 15 ,"Silver").
          otherwise("Bronze").alias("Badge")
    )
//    val DDT = data_date.withColumn("join_date",to_date(col("join_date")))

    // ======= Spark SQL ====

    data_date.createOrReplaceTempView("AnyName_11")

    spark.sql("""
  SELECT * FROM AnyName_11
""")
    //============= Q12 SCALA Spark===========

data_date.select(
  col("name"),
  col("email"),
  col("join_date"),
  when(lower(col("designation")).startsWith("senior") && to_date(col("join_date")) < lit("2021-01-01").cast("date"),"Legacy Hire" ).
    otherwise("Standard Hire").alias("Legacy Hire"),
  when(regexp_extract(col("email"),"@([^.]+)",1).contains("gmail"),"GmailUser").
    otherwise("NOt Gmail User").alias("DomainProvider"),
  when(lower(col("designation")).contains("data"),"Technical").
    when(lower(col("designation")).contains("analyst"),"Business").otherwise("LeaderShip").alias("designation_source")
)

    // ======= Q13 Spark SQL ====

    data_date.createOrReplaceTempView("AnyName_12")

    spark.sql("""
  SELECT * FROM AnyName_12 """)


    //============= Q13 SCALA Spark===========

    data_date.select(
      col("name"),
      col("email"),
      col("join_date"),
      col("designation"),
      when(lower(col("designation")).contains("intern") && months_between(current_date(),to_date(col("join_date"),"yyyy-MM-dd"))  < 6 ,"Extend Probation" ).
        otherwise("Normal").alias("Task"),
      when(col("email").rlike("gmail|company"), "ValidEmailID").otherwise("Not Valid").alias("EmailValidation"),
      when(lower(col("name")).contains("a") || lower(col("name")).startsWith("a"),"Pattern Hit").otherwise("Safe").alias("Name_Check")

    )

    // ======= q14 Spark SQL ====

    data_date.createOrReplaceTempView("AnyName_June13")

    spark.sql("""
  SELECT * FROM AnyName_June13
""")

    //============= Q14 SCALA Spark===========

    data_date.select(
      col("name"),
      col("join_date"),
      col("salary"),
      concat(substring(col("name"),1,1), year(to_date(col("join_date"))),substring(col("salary").cast("string"),-3,3)).alias(" job_code"),
      when(year(to_date(col("join_date"))) < 2020, "2010s").
        when(year(to_date(col("join_date"))) < 2030, "2020s").alias("join decade"),
      when(round(months_between(current_date(), to_date(col("join_date"))))/12 <= 2, "Active").otherwise("Dormant").alias("active_status")

    )
    // ======= Spark SQL ====

    data_date.createOrReplaceTempView("AnyName_June14")

    spark.sql("""
  SELECT * FROM AnyName_June14
""")


    //============= Q15 SCALA Spark===========

    data_date.withColumn("is_corporate_email",
      col("email").endsWith("company.org")
    ).select(
      col("name"),
      col("join_date"),
      col("salary"),
      col("designation"),
      col("is_corporate_email"),
      lower(regexp_replace(col("designation")," ","_")).alias("designation_snake_case"),
      round(months_between(current_date(),col("join_date"))).alias("No_ofMonths"),
      round(col("salary")/round(months_between(current_date(),col("join_date")))).alias("Comp_Index")

//      when(regexp_extract(col("email"),"@([^.]+)",1) === "company", "Corporate ID").as("Email")
    )

    // ======= Spark SQL ====

    data_date.createOrReplaceTempView("AnyName_June15")

    spark.sql("""
  SELECT * FROM AnyName_June15
""")

    //============= SCALA Spark===========
  }

}
