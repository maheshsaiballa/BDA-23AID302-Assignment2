# Assignment 2 – Sales Data Processing and Business Intelligence Using Spark DataFrames

**Run:** open this folder in VS Code and run `sbt "run"` from the project root → screenshots at http://localhost:4040 (Jobs, Stages, **SQL / DataFrame**, Storage) → press ENTER when prompted. The default CSV path is `sales_data.csv` in this folder.

## Dataset – `sales_data.csv`
300 transactions of a retail chain, Jan–Dec 2025, 6 stores (Chennai, Bengaluru, Mumbai, Delhi, Hyderabad, Kolkata), 5 categories, 25 products.
Columns: `TransactionID, ProductName, Category, StoreLocation, QuantitySold, UnitPrice, TransactionDate`.
**10 rows deliberately contain missing or invalid values** (empty cells, negative quantity/price, `abc` as quantity, impossible date `2025-13-45`) to demonstrate data-quality checks. After cleaning, **290** rows remain.

## Task-to-code map (`SalesAnalysis.scala`)
| Task | Implementation |
|---|---|
| 2. Load CSV | `spark.read.option("header","true").csv(...)`, then `cast` to Integer/Double/Date |
| 3a. Schema | `printSchema`, `count`, `columns`, `show`, `describe` |
| 3b. Missing/invalid | null counts per column, failed type conversions, values ≤ 0, list of bad rows, `na.drop` + `filter` |
| 3c. Total per transaction | `withColumn("TotalSales", QuantitySold * UnitPrice)` |
| 3d. Revenue by category | `groupBy("Category").agg(sum)` |
| 3e. Top 5 products | `groupBy("ProductName").agg(sum("QuantitySold")).orderBy(desc).limit(5)` |
| 3f. Location revenue | `groupBy("StoreLocation").agg(sum, avg, count)` |
| 3g. Sales > ₹10,000 | `filter(col("TotalSales") > 10000)` |
| 4. Group/agg/sort/filter | Location × Category with HAVING-style filter, monthly trend, Spark SQL version |
| 5. RDD vs DataFrame | same query both ways, timing, lineage vs Catalyst plan, comparison table |
| 6. Execution plan | `explain(true)`, `explain("formatted")` + Spark UI SQL tab |
| 7. Lazy evaluation | 5 transformations take ~0 ms and run no job; `count()` runs it; plan shows **PushedFilters** + column pruning |

## Expected key results
- Revenue by category: Electronics ≈ ₹26.5 L > Clothing ≈ ₹9.85 L > Home & Kitchen ≈ ₹9.55 L > Stationery > Groceries
- Top 5 products by units: Cooking Oil 1L (149), Saree (126), Wheat Flour 5kg (122), Calculator (92), Pen Set (87)
- Highest-revenue store: **Chennai** (≈ ₹11.9 L), then Hyderabad, Mumbai, Kolkata, Bengaluru, Delhi

## 5. RDD vs DataFrame
| Aspect | RDD | DataFrame |
|---|---|---|
| Data representation | Distributed collection of JVM objects | Distributed table of rows with named, typed columns (schema) |
| Optimisation | None – Spark runs exactly the lambdas written | **Catalyst** optimiser rewrites the query; **Tungsten** generates compact bytecode |
| Memory | Java objects (more memory, more GC) | Binary columnar/row format, off-heap, much smaller |
| API | Functional: `map`, `reduceByKey` | Declarative: `select`, `groupBy`, `agg`, plus SQL |
| Type safety | Compile-time | Column names checked at runtime |
| Speed on structured data | Slower | Faster (predicate pushdown, column pruning, whole-stage codegen) |
| Use when | Unstructured data, fine low-level control | Structured/semi-structured analytics |

**Observation:** both produced identical revenue-by-category totals. The RDD's `toDebugString` shows only the raw lineage; the DataFrame's `explain()` shows a `HashAggregate (partial) → Exchange hashpartitioning → HashAggregate (final)` plan with `WholeStageCodegen`, i.e. Spark optimised it. On this small file timings are similar (milliseconds); on large data the DataFrame is usually considerably faster.

## 6. Execution plan & DAG
`explain(true)` prints four plans:
1. **Parsed logical plan** – the query as written.
2. **Analyzed logical plan** – column names and types resolved against the schema.
3. **Optimized logical plan** – Catalyst rules applied (filters pushed down, projections pruned, constants folded).
4. **Physical plan** – actual operators: `FileScan csv`, `Filter`, `HashAggregate`, `Exchange` (shuffle), `Sort`.

In the Spark UI: **SQL / DataFrame** tab → click a query to see the operator graph; **Jobs → DAG Visualization** shows stages separated at every `Exchange` (shuffle).

## 7. Lazy evaluation & how Spark optimises DataFrame queries
- Defining `read → withColumn → filter → filter → select` took ~0 ms and created **no job**; Spark only built a logical plan. The `count()` action triggered the job.
- Because the full plan is known before execution, Catalyst can:
  - **Combine filters** – the two `filter`s become one `Filter (StoreLocation = Chennai AND QuantitySold > 2)`.
  - **Predicate pushdown** – the filters appear as `PushedFilters: [EqualTo(StoreLocation,Chennai), GreaterThan(QuantitySold,2)]` in the scan, so rows are dropped while reading.
  - **Column pruning** – `ReadSchema` lists only the needed columns.
  - **Whole-stage code generation** (Tungsten) – several operators fused into one Java function (`*(1)` prefixes in the plan).
  - **Adaptive Query Execution** (AQE, on by default in Spark 3.5) – re-optimises at runtime, e.g. coalescing shuffle partitions (`AdaptiveSparkPlan` in the plan).
