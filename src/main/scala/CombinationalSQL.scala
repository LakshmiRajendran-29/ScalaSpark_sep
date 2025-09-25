import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

// SPARK SQL
object CombinationalSQL {
  def main(args: Array[String]): Unit = {

        val sparkconf =new SparkConf()
        sparkconf.set("spark.app.name","Spark-DateTime")
        sparkconf.set("spark.master","local[*]")

        val spark = SparkSession.builder()
          .config(sparkconf)
          .getOrCreate()

        import spark.implicits._

        val data = List(
          ("Karthik", "karthik@gmail.com", "2023-12-12", "Data Engineer", 85000),
          ("Veer", "veer@yahoo.com", "2022-11-01", "Business Analyst", 65000),
          ("Veena", "veena@company.org", "2024-06-15", "Data Scientist", 105000),
          ("Vinay", "vinay@gmail.com", "2025-01-11", "Intern", 25000),
          ("Vijay", "vijay@hotmail.com", "2020-05-22", "Senior Manager", 125000)).
          toDF("name", "email", "join_date", "designation", "salary")

        val data_date = data.withColumn("join_date",to_date(col("join_date"),"yyyy-MM-dd"))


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
""").explain()


//    data_date.createOrReplaceTempView("AnyName_ss")
//
//    spark.sql("""
//    SELECT
//        CONCAT(LOWER(name), '_', regexp_extract(email, '@(\\w+)', 1)) AS username,
//        CONCAT(LOWER(name), '_', regexp_extract(email, '@([^.]+)', 1)) AS username1,
//        join_date AS joining_date,
//        designation AS Job_Title,
//        email,salary,
//        CASE
//            WHEN ROUND(months_between(current_date(),join_date))/12 < 1 THEN "Junior"
//            WHEN ROUND(months_between(current_date(),join_date))/12 BETWEEN 1 AND 3 THEN "Experienced"
//            ELSE "Senior-Level"
//        END AS Exp_level,
//        TRIM(email) AS TrimmedEmail,
//      length(trim(email)) AS Trimmed,
//      length(email) AS Nontrimmed
//    FROM AnyName_ss
//""")

//    ==== Q5

//    data_date.createOrReplaceTempView("AnyName_sss")
//
//    spark.sql("""
//          SELECT
//            email,
//            REGEXP_EXTRACT(email,"@([^.]+)",1) AS Domain_Slug ,
//            QUARTER(join_date) AS Quarter_No,
//            DATEDIFF(current_date(), TO_DATE(join_date)) AS No_of_Days,
//            CASE
//              WHEN DATEDIFF(current_date(),TO_DATE(join_date)) <= 365 THEN "Active"
//              ELSE "Inactive"
//              END As Active_Flag,
//            INITCAP(designation) AS Job_Title,
//            email AS email_address
//          FROM AnyName_sss
//    """)

    // ==== Q 6

//    data_date.createOrReplaceTempView("AnyName_dt")
//
//    spark.sql("""
//          SELECT *,
//          CONCAT(LOWER(SUBSTRING(name,1,3)),YEAR(TO_DATE(join_date))) AS Login_Id,
//          designation AS designation_title,
//          ROUND(MONTHS_BETWEEN(current_date(),TO_DATE(join_date))) AS Service_Months,
//          CASE
//            WHEN email LIKE "%company%" THEN "Corporate"
//            ELSE "Public"
//          END AS Email_Type
//          FROM AnyName_dt
//""")
// Q 7

//    data_date.createOrReplaceTempView("AnyName_te")
//
//    spark.sql("""
//          SELECT *,
//          LOWER(TRIM(email)) AS Standard_Email,
//          CONCAT(LOWER(SUBSTRING(name,1,3)),YEAR(TO_DATE(join_date))) AS Login_Id,
//          designation AS designation_title,
//          ROUND(MONTHS_BETWEEN(current_date(),TO_DATE(join_date))) AS Service_Months,
//          CASE
//            WHEN (ROUND(MONTHS_BETWEEN(current_date(),TO_DATE(join_date))) /12 > 4 )
//             AND
//             salary < 6000
//             THEN "High"
//             WHEN ROUND(MONTHS_BETWEEN(current_date(),TO_DATE(join_date))) /12 < 2 THEN "Low"
//            ELSE "Medium"
//          END AS attrition_risk,
//          CASE
//            WHEN designation LIKE "Senior%" THEN "L3"
//            ELSE "L2"
//          END AS Role_Band
//          FROM AnyName_te
//""")

//    === Q8

//    data_date.createOrReplaceTempView("AnyName_tes")
//
//    spark.sql("""
//          SELECT *,
//          CASE
//            WHEN YEAR(join_date) < 2022 THEN "Old Batch"
//            WHEN YEAR(join_date) BETWEEN 2022  AND 2023 THEN "Mid Batch"
//            WHEN YEAR(join_date) > 2023 THEN "New Batch"
//          END AS attrition_risk,
//          CASE
//            WHEN email LIKE CONCAT("%",LOWER(name),"%") THEN "Matched"
//            ELSE "Not Matched"
//          END AS brand_matched_email
//          FROM AnyName_tes
//""")


//    Q9 SQL


//    data_date.createOrReplaceTempView("AnyName_Tit")
//    spark.sql(
//      """
//        SELECT *,
//        DATE_FORMAT(TO_DATE(join_date, 'yyyy-MM-dd'),'EEEE') AS Day_Name,
//        CASE
//          WHEN DATE_FORMAT(TO_DATE(join_date, 'yyyy-MM-dd'),'EEEE') IN ('Saturday','Sunday') THEN 'Weekend_Joiner'
//          ELSE 'WeekDay_Joiner'
//        END AS Joiner_Week,
//        CASE
//            WHEN email rlike('gmail|yahoo|hotmail') THEN 'Popular_Email'
//            ELSE 'UnPopular'
//        END AS Domain_Provider,
//        CASE
//          WHEN ROUND(MONTHS_BETWEEN(CURRENT_DATE(), TO_DATE(join_date,'yyyy-MM-dd')) / 12,2) < 1 THEN 'Freshers'
//          WHEN ROUND(MONTHS_BETWEEN(CURRENT_DATE(), TO_DATE(join_date,'yyyy-MM-dd')) / 12,2) BETWEEN 1 AND 3 THEN 'Stable'
//          WHEN ROUND(MONTHS_BETWEEN(CURRENT_DATE(), TO_DATE(join_date,'yyyy-MM-dd')) / 12,2) >= 3 THEN 'Long_Term'
//          ELSE 'NA'
//        END AS Tenure
//
//      FROM AnyName_Tit
//
//        """)



//
//
//    data_date.select(
//      col("name"),
//      col("email"),
//      when(round(months_between(current_date(), col("join_date"))) <= 6 , "H1").
//        otherwise("H2").alias("join_half"),
//      regexp_extract(col("email"),"@([^.]+)",1).alias("Email_Provider"),
//      when((col("salary")>100000) && ((round(months_between(current_date(),to_date(col("join_date"),"yyyy-MM-dd")))/12) < 2),"Yes")
//        .otherwise("No").alias("overpaid_flag")
//    )
//


    // ========== Q10


//    data_date.createOrReplaceTempView("AnyName_Dayname")
//    spark.sql(
//      """
//        SELECT *,
//          REGEXP_EXTRACT(email,"@([^.]+)",1) AS Email_Provider,
//        CASE
//          WHEN salary > 100000 AND ROUND(MONTHS_BETWEEN(CURRENT_DATE(), TO_DATE(join_date,'yyyy-MM-dd'))/12,1) < 2 THEN 'Yes'
//          ELSE 'No'
//        END AS OverPaid,
//        CASE
//            WHEN email RLIKE 'gmail|yahoo|hotmail' THEN 'Popular_Email'
//            ELSE 'UnPopular'
//        END AS Domain_Provider,
//        CASE
//          WHEN MONTHS_BETWEEN(CURRENT_DATE(),TO_DATE(join_date,'yyyy-MM-dd')) <= 6  THEN 'H1'
//          ELSE 'H2'
//        END AS join_half
//
//      FROM AnyName_Dayname
//
//        """).show()

//    data_date.withColumn("Seniority-Level",
//        when(col("designation").contains("Senior"),10).otherwise(0)
//          +
//          when(round(months_between(current_date(), col("join_date")))/12 > 2, 5).otherwise(0)
//          +
//          when(col("salary")> 90000, 5).otherwise(0))
//      .select(
//        col("name"),
//        col("email"),
//        col("Seniority-Level"),
//        when(regexp_extract(col("email"),"@([^.]+)",1).contains("gmail"),"GamilUser").
//          otherwise("NOt Gmail User").alias("DomainProvider"),
//        when(col("Seniority-Level") >= 20, "Gold").
//          when(col("Seniority-Level") >= 15 ,"Silver").
//          otherwise("Bronze").alias("Badge")
//      )

//    data_date.createOrReplaceTempView("AnyName_Dayna")
//        spark.sql(
//          """
//              WITH cteSeniority AS (
//                SELECT *,
//
//                      CASE
//                        WHEN email LIKE '%gmail%' THEN 'Yes'
//                        ELSE 'No'
//                      END AS is_gmail_user,
//            (
//              CASE
//                WHEN designation LIKE '%Senior%' THEN 10
//                ELSE 0 END
//              +
//              CASE
//                WHEN ROUND(MONTHS_BETWEEN(CURRENT_DATE(), TO_DATE(join_date, 'yyyy-MM-dd')) / 12, 2) > 2 THEN 5
//                ELSE 0 END
//              +
//              CASE
//                WHEN salary > 90000 THEN 5
//                ELSE 0 END
//            ) AS seniorityScore
//             FROM AnyName_Dayna
//)
//            SELECT *,
//                CASE
//                  WHEN seniorityScore >= 20 THEN 'Gold'
//                  WHEN seniorityScore BETWEEN 15 AND 19 THEN 'Silver'
//                  ELSE 'Bronze'
//                END AS badge
//        FROM cteSeniority
//
//              """).show()

//    data_date.select(
//      col("name"),
//      col("email"),
//      col("join_date"),
//      year(to_date(col("join_date"),"yyyy-MM-dd")),
//      when(
//        (lower(col("designation")).startswith("senior"))
//          &
//          (year(to_date(col("join_date"), "yyyy-MM-dd")) < 2021),"Legacy Hire").
//        otherwise("Standard Hire").alias("Legacy Hire")
//    ).show()


//
//    data_date.createOrReplaceTempView("AnyName_Daynamesd")
//            spark.sql(
//              """
//                 SELECT * ,
//                 CASE
//                  WHEN designation LIKE "Senior%" AND YEAR(TO_DATE(join_date, "yyyy-MM-dd")) < 2023 THEN "LegacyHire"
//                  ELSE "StandardHire"
//                 END AS Hire
//                 FROM AnyName_Daynamesd
////
//                """ ).show()

//    data_date.createOrReplaceTempView("AnyName_Exit")
//    spark.sql(
//      """
//         SELECT *,
//         CASE
//           When designation LIKE "%Intern%" AND MONTHS_BETWEEN(CURRENT_DATE(), TO_DATE(join_date,"yyyy-MM-dd")) < 6 THEN "EXTEND Probation"
//           ELSE "NORMAL"
//         END AS Exit,
//         CASE
//          WHEN email RLIKE 'gmail|company' THEN "ValidEmail"
//          ELSE "NOtValid"
//         END AS EmailValidation,
//         CASE
//          WHEN LOWER(name) LIKE "%a%" OR LOWER(name) LIKE "a%" THEN "PatternHit"
//          ELSE "Safe"
//         END AS NameCheck
//      FROM AnyName_Exit
//        """
//    ).show()
//


//    data_date.createOrReplaceTempView("AnyName_Join")
//        spark.sql(
//          """
//
//          SELECT *,
//              CONCAT(
//                    SUBSTRING(name,1,1),
//                    CAST(year(to_date(join_date,'yyyy-MM-dd')) AS STRING),
//                    SUBSTRING(CAST(salary AS STRING) , -3)
//              ) AS ConCate,
//          CASE
//              WHEN YEAR(TO_DATE(join_date, 'yyyy-MM-dd')) < 2020 THEN '2010s'
//              WHEN YEAR(TO_DATE(join_date, 'yyyy-MM-dd')) < 2030 THEN '2020s'
//              ELSE '2030s'
//          END AS join_decade,
//          CASE
//            WHEN MONTHS_BETWEEN(CURRENT_DATE(), TO_DATE(join_date, 'yyyy-MM-dd')) / 12 <= 2 THEN 'Active'
//            ELSE 'Dormant'
//          END AS active_status
//
//              FROM AnyName_Join
//            """).show()

    data_date.createOrReplaceTempView("AnyName_month")
    spark.sql(
      """
         SELECT *,
         CASE
            WHEN email LIKE '%@company.org' THEN true
            ELSE false
         END AS is_corporate_email,
         LOWER(REGEXP_REPLACE(designation, ' ', '_')) AS designation_snake_case,
         ROUND(MONTHS_BETWEEN(CURRENT_DATE(), TO_DATE(join_date, 'yyyy-MM-dd'))) AS No_ofMonths,
         ROUND(salary / ROUND(MONTHS_BETWEEN(CURRENT_DATE(), TO_DATE(join_date, 'yyyy-MM-dd')))) AS Comp_Index
FROM AnyName_month


 """).show()

  }

}
