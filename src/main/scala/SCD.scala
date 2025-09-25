import org.apache.spark.SparkConf
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._

object SCD {
  def main(args: Array[String]): Unit = {
    val sparkConf = new SparkConf()
    sparkConf.set("spark.app.name","test-app")
    sparkConf.set("spark.master","local[*]")


    val spark = SparkSession.builder()
      .config(sparkConf)
      .getOrCreate()


    val conf=new SparkConf()
    conf.set("spark.app.name","spark-program")
    conf.set("spark.master","local[4]")
    //    conf.set("spark.serializer","org.apache.spark.serializer.KryoSerializer")
    //    conf.set("spark.kryo.registrator","mykyroserialize")
    //    conf.set("spark.kryoserializer.buffer","1024k")


    import spark.implicits._



    val olddata = Seq(
      (1, "Karthik", "karthik.old@gmail.com"),
      (2, "Veer", "veer@gmail.com"),
      (3, "Veena", "veena@gmail.com")
    ).toDF("id", "name", "email")




    val newData = Seq(
      (1, "Karthik", "karthik.new@gmail.com"),
      (2, "Veer", "veer@gmail.com"),
      (4, "NewUser", "newuser@gmail.com")
    ).toDF("id", "name", "email")


    //
    //    1: get the updated records:
    //    =============================


    val updatedRecord=olddata.alias("o")
      .join(newData.alias("new"),olddata("id")===newData("id"),"inner")
      .filter(col("o.email")=!=col("new.email"))
      .select(col("new.id"),col("new.name"),col("new.email")).show()



    // 2nd step : get unchanged records:
    //    ===========================

//    val unchanged_records= olddata.alias("o")
//      .join(updatedRecord.alias("up"),olddata("id")===updatedRecord("id"),"leftanti")



    //    3rd step:
    //      ========
    //
    val new_records= newData.alias("new")
      .join(olddata.alias("o"),olddata("id")===newData("id"),"leftanti")




//    val finaldata=updatedRecord.union(unchanged_records).union(new_records).show()
  }

}
