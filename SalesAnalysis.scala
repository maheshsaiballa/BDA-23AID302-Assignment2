// =====================================================================
// Assignment 2 : DataFrame Operations and Spark Architecture
// Title        : Sales Data Processing and Business Intelligence Using Spark DataFrames
// Subject      : Big Data Analytics (23AID302)
// =====================================================================

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types._
import scala.io.StdIn

object SalesAnalysis {

  def line(title: String): Unit =
    println(s"\n${"=" * 75}\n $title\n${"=" * 75}")

  def time[T](label: String)(block: => T): T = {
    val t0 = System.nanoTime(); val r = block
    println(f"[$label] took ${(System.nanoTime() - t0) / 1e6}%.1f ms"); r
  }

  def main(args: Array[String]): Unit = {

    val dataPath = if (args.nonEmpty) args(0) else "sales_data.csv"

    val spark = SparkSession.builder()
      .appName("Sales Data Processing - DataFrames")
      .master("local[*]")
      .config("spark.sql.shuffle.partitions", "4")          // small data -> fewer shuffle partitions
      .config("spark.sql.legacy.timeParserPolicy", "CORRECTED") // invalid dates -> null
      .getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    import spark.implicits._

    // ------------------------------------------------------------------
    // Task 2 : Load the CSV into a DataFrame
    // (read everything as String first so that bad values are NOT lost,
    //  then cast to proper types -> lets us detect invalid values)
    // ------------------------------------------------------------------
    val rawDF = spark.read
      .option("header", "true")
      .option("inferSchema", "false")
      .csv(dataPath)

    val salesDF = rawDF
      .withColumn("QuantitySold",    col("QuantitySold").cast(IntegerType))
      .withColumn("UnitPrice",       col("UnitPrice").cast(DoubleType))
      .withColumn("TransactionDate", to_date(col("TransactionDate"), "yyyy-MM-dd"))

    // ------------------------------------------------------------------
    // Task 3a : Schema and structure
    // ------------------------------------------------------------------
    line("3a. SCHEMA AND STRUCTURE OF THE DATASET")
    println("Raw schema (as read from CSV):"); rawDF.printSchema()
    println("Typed schema (after casting):"); salesDF.printSchema()
    println(s"Rows = ${salesDF.count()}, Columns = ${salesDF.columns.length}")
    println(s"Columns : ${salesDF.columns.mkString(", ")}")
    salesDF.show(10, truncate = false)
    println("Summary statistics:")
    salesDF.describe("QuantitySold", "UnitPrice").show()

    // ------------------------------------------------------------------
    // Task 3b : Missing / invalid values
    // ------------------------------------------------------------------
    line("3b. MISSING AND INVALID VALUES")
    println("Missing (null / empty) values per column in RAW data:")
    rawDF.select(rawDF.columns.map(c => sum(when(col(c).isNull || trim(col(c)) === "", 1).otherwise(0)).alias(c)): _*).show()

    // invalid = value present in raw file but could not be converted to the right type
    val qty   = col("QuantitySold").cast(IntegerType)
    val price = col("UnitPrice").cast(DoubleType)
    val date  = to_date(col("TransactionDate"), "yyyy-MM-dd")
    val invalidConv = rawDF.select(
        sum(when(col("QuantitySold").isNotNull && qty.isNull, 1).otherwise(0)).alias("Qty_NotANumber"),
        sum(when(col("UnitPrice").isNotNull && price.isNull, 1).otherwise(0)).alias("Price_NotANumber"),
        sum(when(col("TransactionDate").isNotNull && date.isNull, 1).otherwise(0)).alias("Bad_Date"),
        sum(when(qty <= 0, 1).otherwise(0)).alias("Qty_Negative_or_0"),
        sum(when(price <= 0, 1).otherwise(0)).alias("Price_Negative_or_0"))
    println("Invalid values:"); invalidConv.show()

    val badRows = salesDF.filter(
      col("ProductName").isNull || col("StoreLocation").isNull ||
      col("QuantitySold").isNull || col("UnitPrice").isNull || col("TransactionDate").isNull ||
      col("QuantitySold") <= 0 || col("UnitPrice") <= 0)
    println(s"Rows containing missing/invalid data: ${badRows.count()}")
    badRows.show(truncate = false)

    // Cleaning strategy: drop rows that cannot be used for revenue analysis
    val cleanDF = salesDF.na.drop(Seq("ProductName", "StoreLocation", "QuantitySold", "UnitPrice", "TransactionDate"))
      .filter(col("QuantitySold") > 0 && col("UnitPrice") > 0)
      .cache()
    println(s"Clean rows kept for analysis: ${cleanDF.count()}")

    // ------------------------------------------------------------------
    // Task 3c : Total sales amount per transaction
    // ------------------------------------------------------------------
    line("3c. TOTAL SALES AMOUNT FOR EACH TRANSACTION")
    val withTotal = cleanDF.withColumn("TotalSales", round(col("QuantitySold") * col("UnitPrice"), 2)).cache()
    withTotal.select("TransactionID", "ProductName", "QuantitySold", "UnitPrice", "TotalSales").show(15, truncate = false)

    // ------------------------------------------------------------------
    // Task 3d : Revenue per category
    // ------------------------------------------------------------------
    line("3d. TOTAL REVENUE BY PRODUCT CATEGORY")
    withTotal.groupBy("Category")
      .agg(round(sum("TotalSales"), 2).alias("TotalRevenue"), count("*").alias("Transactions"))
      .orderBy(desc("TotalRevenue"))
      .show(truncate = false)

    // ------------------------------------------------------------------
    // Task 3e : Top 5 best-selling products (by quantity)
    // ------------------------------------------------------------------
    line("3e. TOP FIVE BEST-SELLING PRODUCTS (by quantity sold)")
    withTotal.groupBy("ProductName", "Category")
      .agg(sum("QuantitySold").alias("UnitsSold"), round(sum("TotalSales"), 2).alias("Revenue"))
      .orderBy(desc("UnitsSold"))
      .limit(5)
      .show(truncate = false)

    // ------------------------------------------------------------------
    // Task 3f : Location-wise revenue
    // ------------------------------------------------------------------
    line("3f. LOCATION-WISE REVENUE")
    withTotal.groupBy("StoreLocation")
      .agg(round(sum("TotalSales"), 2).alias("Revenue"), round(avg("TotalSales"), 2).alias("AvgBill"), count("*").alias("Transactions"))
      .orderBy(desc("Revenue"))
      .show(truncate = false)

    // ------------------------------------------------------------------
    // Task 3g : Transactions with total sales > 10,000
    // ------------------------------------------------------------------
    line("3g. TRANSACTIONS WHERE TOTAL SALES > Rs.10,000")
    val bigTx = withTotal.filter(col("TotalSales") > 10000).orderBy(desc("TotalSales"))
    println(s"Number of such transactions: ${bigTx.count()}")
    bigTx.select("TransactionID", "ProductName", "StoreLocation", "QuantitySold", "UnitPrice", "TotalSales").show(20, truncate = false)

    // ------------------------------------------------------------------
    // Task 4 : Grouping, aggregation, sorting, filtering
    // ------------------------------------------------------------------
    line("4. GROUPING + AGGREGATION + SORTING + FILTERING")
    println("Revenue by Location x Category, only combinations with revenue > 50,000:")
    withTotal.groupBy("StoreLocation", "Category")
      .agg(round(sum("TotalSales"), 2).alias("Revenue"), sum("QuantitySold").alias("Units"),
           round(max("TotalSales"), 2).alias("MaxBill"), round(min("TotalSales"), 2).alias("MinBill"))
      .filter(col("Revenue") > 50000)                              // like SQL HAVING
      .orderBy(col("StoreLocation"), desc("Revenue"))
      .show(40, truncate = false)

    println("Monthly revenue trend:")
    withTotal.withColumn("Month", date_format(col("TransactionDate"), "yyyy-MM"))
      .groupBy("Month").agg(round(sum("TotalSales"), 2).alias("Revenue"), count("*").alias("Transactions"))
      .orderBy("Month").show(12)

    println("Same query using Spark SQL:")
    withTotal.createOrReplaceTempView("sales")
    spark.sql(
      """SELECT Category, StoreLocation, ROUND(SUM(TotalSales),2) AS Revenue
        |FROM sales GROUP BY Category, StoreLocation
        |HAVING SUM(TotalSales) > 100000 ORDER BY Revenue DESC""".stripMargin).show(truncate = false)

    // ------------------------------------------------------------------
    // Task 5 : RDD vs DataFrame
    // ------------------------------------------------------------------
    line("5. RDD vs DATAFRAME (same query: revenue by category)")
    val salesRDD = withTotal.rdd.map(r => (r.getAs[String]("Category"), r.getAs[Double]("TotalSales")))
    val rddRes = time("RDD reduceByKey") {
      salesRDD.reduceByKey(_ + _).sortBy(-_._2).collect()
    }
    rddRes.foreach { case (c, v) => println(f"  $c%-16s $v%14.2f") }

    val dfRes = time("DataFrame groupBy") {
      withTotal.groupBy("Category").agg(sum("TotalSales").alias("Rev")).orderBy(desc("Rev")).collect()
    }
    dfRes.foreach(r => println(f"  ${r.getString(0)}%-16s ${r.getDouble(1)}%14.2f"))

    println("\nRDD lineage (no optimizer, executes exactly what we wrote):")
    println(salesRDD.reduceByKey(_ + _).toDebugString)
    println("\nDataFrame plan (optimized by Catalyst):")
    withTotal.groupBy("Category").agg(sum("TotalSales")).explain()

    println(
      """
        |+----------------------+-------------------------------+----------------------------------------+
        || Aspect               | RDD                           | DataFrame                              |
        |+----------------------+-------------------------------+----------------------------------------+
        || Data representation  | Distributed JVM objects       | Distributed rows with a named schema   |
        || Schema               | None (compiler knows type)    | Yes (columns + data types)             |
        || Optimization         | None - runs code as written   | Catalyst optimizer + Tungsten engine   |
        || Memory / storage     | Java objects, GC heavy        | Compact binary (off-heap) format       |
        || API style            | Functional (map/reduceByKey)  | Declarative (select/groupBy) + SQL     |
        || Type safety          | Compile time                  | Runtime (column names checked late)    |
        || Performance          | Slower for structured data    | Faster (predicate pushdown, codegen)   |
        || Best for             | Unstructured / low-level ops  | Structured / tabular analytics         |
        |+----------------------+-------------------------------+----------------------------------------+
        |""".stripMargin)

    // ------------------------------------------------------------------
    // Task 6 : Execution plan / DAG
    // ------------------------------------------------------------------
    line("6. EXECUTION PLAN (Parsed -> Analyzed -> Optimized -> Physical)")
    val planQuery = withTotal.filter(col("Category") === "Electronics")
      .groupBy("StoreLocation").agg(sum("TotalSales").alias("Revenue"))
      .orderBy(desc("Revenue"))
    planQuery.explain(true)
    println("Formatted physical plan:")
    planQuery.explain("formatted")
    planQuery.show()

    // ------------------------------------------------------------------
    // Task 7 : Lazy evaluation and query optimisation
    // ------------------------------------------------------------------
    line("7. LAZY EVALUATION + CATALYST OPTIMISATION")
    val schema = StructType(Seq(
      StructField("TransactionID", StringType), StructField("ProductName", StringType),
      StructField("Category", StringType), StructField("StoreLocation", StringType),
      StructField("QuantitySold", IntegerType), StructField("UnitPrice", DoubleType),
      StructField("TransactionDate", DateType)))

    val lazyDF = time("Defining 5 transformations") {
      spark.read.option("header", "true").schema(schema).csv(dataPath)
        .withColumn("TotalSales", col("QuantitySold") * col("UnitPrice"))
        .filter(col("StoreLocation") === "Chennai")
        .filter(col("QuantitySold") > 2)
        .select("ProductName", "TotalSales")
    }
    println("-> No Spark job ran above (check the Jobs tab: no new job). Only a logical plan was built.")
    println("\nOptimized plan: see that both filters are MERGED and PUSHED DOWN into the CSV scan (PushedFilters),")
    println("and only the needed columns are read (ReadSchema = column pruning):")
    lazyDF.explain(true)
    time("Action count() - job actually executes") { println(s"Result rows = ${lazyDF.count()}") }
    lazyDF.show(5, truncate = false)

    println("\n>>> Spark UI: http://localhost:4040  -> Jobs, Stages, SQL / DataFrame (query DAGs), Storage")
    println(">>> Take your screenshots, then press ENTER here to stop Spark...")
    StdIn.readLine()
    spark.stop()
  }
}
