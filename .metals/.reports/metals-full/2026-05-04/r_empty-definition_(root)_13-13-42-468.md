error id: file:///C:/Users/ugoet/ugo-dev/sparksqlapi_example/src/main/scala/edu/vcu/sparksqlapi_example/MergeCrashData.scala:
file:///C:/Users/ugoet/ugo-dev/sparksqlapi_example/src/main/scala/edu/vcu/sparksqlapi_example/MergeCrashData.scala
empty definition using pc, found symbol in pc: 
empty definition using semanticdb
empty definition using fallback
non-local guesses:
	 -spark/implicits/rw.
	 -spark/implicits/rw#
	 -spark/implicits/rw().
	 -rw.
	 -rw#
	 -rw().
	 -scala/Predef.rw.
	 -scala/Predef.rw#
	 -scala/Predef.rw().
offset: 886
uri: file:///C:/Users/ugoet/ugo-dev/sparksqlapi_example/src/main/scala/edu/vcu/sparksqlapi_example/MergeCrashData.scala
text:
```scala
package edu.vcu.sparksqlapi_example

import org.apache.spark.{SparkConf, SparkContext}
import org.apache.spark.sql.SparkSession

object MergeCrashData extends App{
    val spark = SparkSession.builder()
        .appName("OD Causes Example")
        .master("local[*]")
        .getOrCreate()

    // this import allows us to use Scala primitives in Spark datasets. Scala primitives are Java primitives, 
    // which are not serializable. 
    import spark.implicits._
    
    // read OD data
    val odData = spark.read.format("csv")
        .option("header", "true")
        .option("sep", ",")
        .load(args(0))
    // read crash data
    val crashData = spark.read.format("csv")
        .option("header", "true")
        .option("sep", ",")
        .load(args(1))

    // add schema

    val selectedOdData = odData.map({rw => rw.getAs[String]("Overdose ED Visit Year")
    rw@@.getAs[String]("Overdose ED Visit Drug Type"), rw.getAs[String]("Overdose ED Visit Patient Geography Name"), ("Overdose ED Visit Rate per 10,000 visits")
        })
}

```


#### Short summary: 

empty definition using pc, found symbol in pc: 