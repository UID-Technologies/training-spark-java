# Lab 06 – User-Defined Functions (UDFs) in Apache Spark

| | |
| --- | --- |
| Duration | 40 minutes |
| Level | Intermediate to Advanced |
| Domain | Banking transaction risk classification |
| Prerequisite | Lab 00 cluster running. No class or data file from another lab is required |
| Technologies | Java UDF, Spark SQL, Dataset API, Catalyst plans |
| Java class | `TransactionUdfLab.java` |

## **Description**

The risk team has a classification rule and a fee rule that several jobs must share. You will register both rules as Java UDFs, call them from the DataFrame API and from Spark SQL, and then compare the classification with the same rule written as built-in `when` expressions.

The fee rule in this lab depends on the transaction type. It is not the 1% fee used in Lab 05.

This is a batch job. It does not start a streaming query. The application caches one million generated rows, checks that both implementations return the same counts, prints a short timing comparison, and then waits so you can open the Spark UI.

## **Learning outcomes**

- Register a one-argument UDF and a two-argument UDF.
- Call those functions from `callUDF` and from Spark SQL.
- Handle null and negative amounts without failing the task.
- Read a UDF call and a `CASE WHEN` expression in the physical plan.
- Compare timings only after the results have been shown to match.

## **Files this lab creates**

- `src/main/java/com/training/spark/TransactionUdfLab.java`

The one million rows are generated inside Spark. No input file is required.

## **Setup**

1. Open a terminal in the Lab 00 project folder:

   ```
   cd $HOME\spark-java-training
   ```

2. Start the cluster if it is stopped:

   ```
   docker compose up -d
   ```

3. Confirm `spark-master`, `spark-worker-1`, `spark-worker-2`, and `spark-client` are running.
4. Confirm both workers are alive at http://localhost:8080.
5. Stop any application still using port 4040.

If the cluster does not exist, complete [Lab 00](00-setup-apache-spark-standalone-cluster.md) first.

## **1. Understand user-defined functions**

A UDF is a function you register with Spark so that a DataFrame column or a SQL query can call it. Use one when the business rule is not a good fit for the built-in functions. Prefer a built-in expression when the rule can be written with `when`, `round`, arithmetic, or the other functions in `org.apache.spark.sql.functions`.

The classification rule for this lab:

| Amount | Risk |
| --- | --- |
| Null, or below 0 | INVALID |
| Above ₹30,000 | HIGH |
| Above ₹10,000 and up to ₹30,000 | MEDIUM |
| 0 through ₹10,000 | LOW |

Exactly 10,000 is LOW. Exactly 30,000 is MEDIUM. The comparisons are "greater than", not "greater than or equal to".

Built-in functions you will see beside the UDF include `when`, `round`, `sum`, and `count`.

### **1.1 Where the UDF runs**

The driver registers the function. For a distributed dataset, the function body runs inside the executor tasks that own the partitions. It does not run once on the driver for the whole dataset.

### **1.2 Java UDF compared with a built-in function**

| Characteristic | Built-in Spark function | Java UDF |
| --- | --- | --- |
| Implementation | A Spark expression | Your Java method |
| Catalyst | Can see the expression | Cannot see inside the method |
| Optimization | Can rewrite and prune around the expression | The call stays a black box |
| Execution | Spark's expression evaluator | A JVM call per value, plus boxing |
| Custom policy | Only if a built-in expression can state it | Any deterministic Java logic |
| Speed | Often better, not guaranteed on a tiny run | Measure it |

A Java UDF runs in the executor JVM. It is not a Python UDF and it does not talk to a Python worker. It still has call and conversion overhead, and Catalyst cannot fold or reorder the code inside the method.

The fee examples below are training numbers, not a bank's tariff. Money in a production job should use decimal arithmetic. This lab uses `double` so the example stays small.

### **1.3 Worked fee example**

Amount ₹25,000 and type `CARD` uses the 2% CARD rate.

```text
Risk: 25000 is above 10000 and not above 30000, so MEDIUM
Fee:  25000 * 0.02 = 500.00
```

| Type | Rate |
| --- | --- |
| UPI | 0% |
| CARD | 2% |
| NEFT | 0.5% |
| Anything else, including RTGS | 1% |

A null amount, a negative amount, or a null type produces a null fee. The risk UDF still returns `INVALID` for a null or negative amount.

## **2. Business scenario**

Implement the risk rule once, call it from DataFrame code and from SQL, and prove both calls match a built-in `CASE WHEN` expression. Then run both classification styles over one million generated amounts and record the time.

## **Step 1 – Verify the cluster**

```
cd $HOME\spark-java-training
```

```
docker compose up -d
```

```
docker compose ps
```

Both workers must be running, and port 4040 must be free.

## **Step 2 – Create the Java application**

Create `src/main/java/com/training/spark/TransactionUdfLab.java` and paste this program.

```java
package com.training.spark;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.api.java.UDF1;
import org.apache.spark.sql.api.java.UDF2;
import org.apache.spark.sql.types.DataTypes;

import static org.apache.spark.sql.functions.*;

public class TransactionUdfLab {

    private static Dataset<Row> summarize(
            Dataset<Row> data) {

        return data.groupBy("risk_level")
                .count()
                .orderBy("risk_level");
    }

    private static double measure(
            Dataset<Row> data,
            String label) {

        long start = System.nanoTime();

        summarize(data).show(false);

        double seconds =
                (System.nanoTime() - start)
                / 1_000_000_000.0;

        System.out.printf(
                "%s: %.3f seconds%n",
                label,
                seconds
        );

        return seconds;
    }

    public static void main(String[] args)
            throws Exception {

        long rows = args.length > 0
                ? Long.parseLong(args[0])
                : 1_000_000L;

        SparkSession spark = SparkSession.builder()
                .appName("Banking-UDF-Performance")
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");

        Dataset<Row> data = null;

        try {

            UDF1<Long, String> classifyRisk =
                    amount -> {

                        if (amount == null
                                || amount < 0) {
                            return "INVALID";
                        }

                        if (amount > 30000) {
                            return "HIGH";
                        }

                        if (amount > 10000) {
                            return "MEDIUM";
                        }

                        return "LOW";
                    };

            spark.udf().register(
                    "classify_risk",
                    classifyRisk,
                    DataTypes.StringType
            );

            UDF2<Long, String, Double> calculateFee =
                    (amount, type) -> {

                        if (amount == null
                                || amount < 0
                                || type == null) {
                            return null;
                        }

                        double rate = switch (type) {

                            case "UPI" -> 0.0;

                            case "CARD" -> 0.02;

                            case "NEFT" -> 0.005;

                            default -> 0.01;
                        };

                        return Math.round(
                            amount * rate * 100.0
                        ) / 100.0;
                    };

            spark.udf().register(
                    "calculate_fee",
                    calculateFee,
                    DataTypes.DoubleType
            );

            Dataset<Row> sample = spark.sql("""
                SELECT * FROM VALUES
                ('TXN001', 5000L, 'UPI'),
                ('TXN002', 15000L, 'CARD'),
                ('TXN003', 35000L, 'NEFT'),
                ('TXN004', 30000L, 'CARD'),
                ('TXN005', 10000L, 'UPI'),
                ('TXN006', -100L, 'CARD'),
                ('TXN007', CAST(NULL AS BIGINT), 'NEFT'),
                ('TXN008', 50000L, 'RTGS')
                AS transactions(
                    transaction_id,
                    amount,
                    transaction_type
                )
                """);

            System.out.println("ORIGINAL DATA");

            sample.show(false);

            Dataset<Row> udfResult = sample
                    .withColumn(
                        "risk_level",
                        callUDF(
                            "classify_risk",
                            col("amount")
                        )
                    )
                    .withColumn(
                        "processing_fee",
                        callUDF(
                            "calculate_fee",
                            col("amount"),
                            col("transaction_type")
                        )
                    );

            System.out.println("DATAFRAME UDF RESULTS");

            udfResult.show(false);

            sample.createOrReplaceTempView(
                    "bank_transactions"
            );

            Dataset<Row> sqlResult = spark.sql("""
                SELECT transaction_id,
                       amount,
                       transaction_type,
                       classify_risk(amount)
                           AS risk_level,
                       calculate_fee(
                           amount,
                           transaction_type
                       ) AS processing_fee
                FROM bank_transactions
                """);

            System.out.println("SQL UDF RESULTS");

            sqlResult.show(false);

            if (udfResult.exceptAll(sqlResult).count() != 0
                    || sqlResult.exceptAll(udfResult)
                                .count() != 0) {

                throw new IllegalStateException(
                        "SQL and DataFrame results differ"
                );
            }

            System.out.println(
                "SQL UDF Validation: PASSED"
            );

            Column builtInRisk = when(
                    col("amount").isNull()
                    .or(col("amount").lt(0)),
                    lit("INVALID")
                )
                .when(
                    col("amount").gt(30000),
                    lit("HIGH")
                )
                .when(
                    col("amount").gt(10000),
                    lit("MEDIUM")
                )
                .otherwise(lit("LOW"));

            Dataset<Row> builtInSample = sample
                    .withColumn(
                        "risk_level",
                        builtInRisk
                    );

            System.out.println("BUILT-IN RESULTS");

            builtInSample.show(false);

            long mismatches = udfResult
                    .drop("processing_fee")
                    .exceptAll(builtInSample)
                    .count();

            if (mismatches != 0
                    || builtInSample.exceptAll(
                        udfResult.drop("processing_fee")
                    ).count() != 0) {

                throw new IllegalStateException(
                        "Risk classification differs"
                );
            }

            System.out.println(
                    "Sample Validation: PASSED");

            data = spark.range(0, rows, 1, 16)
                    .selectExpr(
                        "id AS transaction_id",
                        "id % 50000 AS amount"
                    )
                    .cache();

            System.out.println(
                    "Total Records: " + data.count());

            Dataset<Row> udfLarge = data.withColumn(
                    "risk_level",
                    callUDF(
                        "classify_risk",
                        col("amount")
                    )
            );

            Dataset<Row> builtInLarge = data.withColumn(
                    "risk_level",
                    builtInRisk
            );

            System.out.println("UDF EXECUTION PLAN");

            summarize(udfLarge).explain(true);

            System.out.println(
                    "BUILT-IN EXECUTION PLAN");

            summarize(builtInLarge).explain(true);

            summarize(udfLarge).collectAsList();

            summarize(builtInLarge).collectAsList();

            if (!summarize(udfLarge).collectAsList()
                    .equals(
                        summarize(builtInLarge)
                            .collectAsList()
                    )) {

                throw new IllegalStateException(
                        "Large dataset results differ"
                );
            }

            double udfTime = 0;
            double builtInTime = 0;

            for (int i = 0; i < 3; i++) {

                System.out.println(
                        "Benchmark Round " + (i + 1));

                if (i % 2 == 0) {

                    udfTime += measure(
                        udfLarge, "UDF");

                    builtInTime += measure(
                        builtInLarge, "Built-in");

                } else {

                    builtInTime += measure(
                        builtInLarge, "Built-in");

                    udfTime += measure(
                        udfLarge, "UDF");
                }
            }

            System.out.println(
                    "PERFORMANCE SUMMARY");

            System.out.printf(
                    "Average UDF Time: %.3f seconds%n",
                    udfTime / 3
            );

            System.out.printf(
                    "Average Built-in Time: %.3f seconds%n",
                    builtInTime / 3
            );

            System.out.println(
                    "Output Validation: PASSED");

            System.out.println(
                    "Open http://localhost:4040");

            System.out.println(
                    "Press Enter to stop.");

            System.in.read();

        } finally {

            if (data != null) {
                data.unpersist(true);
            }

            spark.stop();
        }
    }
}
```

Save the file.

`UDF1` and `UDF2` are Spark's Java interfaces for one and two arguments. The text blocks and the `switch` expression need Java 17, which is the compiler release in `pom.xml` and the JDK in the Spark image.

## **Step 3 – Understand the single-argument UDF**

```java
UDF1<Long, String> classifyRisk = amount -> {
    if (amount == null || amount < 0) {
        return "INVALID";
    }
    if (amount > 30000) {
        return "HIGH";
    }
    if (amount > 10000) {
        return "MEDIUM";
    }
    return "LOW";
};
```

| Element | Role |
| --- | --- |
| `UDF1<Long, String>` | One `Long` argument, `String` result |
| Null check | Spark SQL nulls arrive as Java null. Unboxing a null into a primitive would fail the task |
| `amount > 30000` | HIGH |
| `amount > 10000` | MEDIUM, after HIGH has already been returned |
| Remaining values | LOW, including 0 and 10,000 |

## **Step 4 – Register the UDF**

```java
spark.udf().register(
    "classify_risk",
    classifyRisk,
    DataTypes.StringType
);
```

The name `classify_risk` is what SQL and `callUDF` use. The registration lasts for this `SparkSession` only. The return type is declared explicitly so the column type is not guessed.

## **Step 5 – Understand the multi-argument UDF**

`UDF2<Long, String, Double>` takes an amount and a transaction type and returns a fee. The rates are in section 1.3. `Math.round(amount * rate * 100.0) / 100.0` rounds to two decimal places. The sample amounts produce whole-number fees, so you will see `0.0`, `300.0`, `175.0`, `600.0`, and `500.0`.

Null is returned, not zero, when the amount or the type cannot be priced.

## **Step 6 – Invoke a UDF using the DataFrame API**

```java
sample.withColumn(
    "risk_level",
    callUDF("classify_risk", col("amount"))
);
```

`callUDF` builds a column. It does not run the function on the driver for every row. The function runs when an action such as `show()` executes.

## **Step 7 – Invoke a UDF using Spark SQL**

```java
sample.createOrReplaceTempView("bank_transactions");
```

After that, `classify_risk(amount)` and `calculate_fee(amount, transaction_type)` are ordinary SQL function calls in this session. The program compares the SQL rows with the DataFrame rows using `exceptAll` in both directions. Both sides must be empty, and the program then prints `SQL UDF Validation: PASSED`.

## **Step 8 – Build the application**

```
docker compose run --rm maven mvn package -DskipTests
```

Expected:

```text
[INFO] BUILD SUCCESS
```

## **Step 9 – Submit the application**

Paste this as one line. Leave the terminal open. The program waits for Enter after the benchmark.

```
docker compose exec spark-client /opt/spark/bin/spark-submit --class com.training.spark.TransactionUdfLab --master spark://spark-master:7077 --deploy-mode client --driver-memory 1g --executor-memory 1g --executor-cores 2 --total-executor-cores 4 --conf spark.driver.host=spark-client --conf spark.driver.bindAddress=0.0.0.0 --conf spark.ui.port=4040 --conf spark.sql.shuffle.partitions=16 /workspace/target/spark-java-training.jar 1000000
```

The final argument is the number of generated rows. Do not add `-T`. PowerShell must receive the command as a single line.

## **Step 10 – Verify the UDF results**

The DataFrame section and the SQL section must show the same eight rows. Fees may be printed as `300.0` rather than `300`. A null fee is printed as `null`, not as `0`.

| Transaction | Amount | Type | Risk | Fee |
| --- | --- | --- | --- | --- |
| TXN001 | 5000 | UPI | LOW | 0 |
| TXN002 | 15000 | CARD | MEDIUM | 300 |
| TXN003 | 35000 | NEFT | HIGH | 175 |
| TXN004 | 30000 | CARD | MEDIUM | 600 |
| TXN005 | 10000 | UPI | LOW | 0 |
| TXN006 | -100 | CARD | INVALID | null |
| TXN007 | null | NEFT | INVALID | null |
| TXN008 | 50000 | RTGS | HIGH | 500 |

Fee check for the rows that are easy to misread:

- TXN003 is HIGH because 35,000 is above 30,000. The NEFT rate is 0.5%, so the fee is `35000 * 0.005 = 175`.
- TXN004 is MEDIUM because 30,000 is not above 30,000. The CARD rate is 2%, so the fee is 600.
- TXN005 is LOW because 10,000 is not above 10,000. UPI is free.
- TXN008 is HIGH. RTGS is not UPI, CARD, or NEFT, so the rate is 1% and the fee is 500.

Then confirm these lines:

```text
SQL UDF Validation: PASSED
Sample Validation: PASSED
```

`Sample Validation: PASSED` means the UDF risk column matches the built-in `when` expression on the eight rows.

## **Step 11 – Understand the equivalent built-in implementation**

```java
Column builtInRisk = when(
        col("amount").isNull()
            .or(col("amount").lt(0)),
        lit("INVALID")
    )
    .when(col("amount").gt(30000), lit("HIGH"))
    .when(col("amount").gt(10000), lit("MEDIUM"))
    .otherwise(lit("LOW"));
```

This is the same decision order as the UDF. In SQL it is a `CASE WHEN` expression. Catalyst can see each branch. It cannot see the branches inside `classify_risk`.

## **Step 12 – Understand why built-in functions are preferable**

Spark can still optimize the shuffle and the aggregate around a UDF. It cannot constant-fold, reorder, or reason about the Java method itself. That is the reason to start with `when` and to keep a UDF for rules that built-in expressions cannot state cleanly.

A faster UDF time on this one-million-row run is possible. Caching, JIT warmup, and a short job can hide the call overhead. The required result is that the counts match. The timing is evidence to discuss, not a claim that one side always wins.

## **Step 13 – Analyze execution plans**

Before the benchmark, the program prints:

```text
UDF EXECUTION PLAN
BUILT-IN EXECUTION PLAN
```

Each `explain(true)` has four sections:

```text
Parsed Logical Plan
Analyzed Logical Plan
Optimized Logical Plan
Physical Plan
```

In the UDF plan, find `classify_risk`. In the built-in plan, find a `CASE WHEN` expression. The surrounding aggregate can look similar. The formatting differs by Spark version and by adaptive execution.

## **Step 14 – Verify the large dataset results**

The generator is `id % 50000` for `id` from 0 through 999,999. Each remainder from 0 through 49,999 occurs `1000000 / 50000 = 20` times. No generated amount is null or negative, so the INVALID bucket is empty.

| Risk | Amounts | Distinct values | Times 20 |
| --- | --- | --- | --- |
| LOW | 0 through 10,000 inclusive | 10,001 | 200,020 |
| MEDIUM | 10,001 through 30,000 inclusive | 20,000 | 400,000 |
| HIGH | 30,001 through 49,999 inclusive | 19,999 | 399,980 |
| **Total** | | | **1,000,000** |

`200020 + 400000 + 399980 = 1000000`.

The summary tables printed during the benchmark must show:

| risk_level | count |
| --- | --- |
| HIGH | 399980 |
| LOW | 200020 |
| MEDIUM | 400000 |

`orderBy("risk_level")` sorts the labels alphabetically, so HIGH is printed before LOW. Both the UDF summary and the built-in summary must show these counts. The program then prints `Output Validation: PASSED`.

## **Step 15 – Compare performance**

The cache is materialized with `count()` before either classification runs. Each implementation is warmed up once. The measured section runs three rounds and alternates which implementation goes first, so one side is not always cold.

```text
PERFORMANCE SUMMARY

Average UDF Time: ... seconds
Average Built-in Time: ... seconds

Output Validation: PASSED
```

Record your numbers:

| | Seconds |
| --- | --- |
| Average UDF time | |
| Average built-in time | |
| UDF time divided by built-in time | |

A ratio above 1 means the UDF rounds took longer. A ratio below 1 means they took less time. Do not treat one classroom run as a production benchmark. Dataset size, cache hits, executor count, and JVM warmup all move the numbers.

## **Step 16 – Analyze Spark UI**

Open http://localhost:4040 while the program is waiting for Enter.

**SQL / DataFrame**

1. Open the completed SQL executions.
2. Find a plan that calls `classify_risk` and a plan that uses `CASE WHEN`.
3. Compare the aggregate and the shuffle.

**Stages**

Compare task time, shuffle read, and shuffle write for a UDF aggregate and a built-in aggregate.

**Executors**

Read completed tasks, task time, and GC time.

**Storage**

The cached input has one million rows. Confirm a cached dataset is listed. The cache is the source data, before the risk column is added, so both implementations read the same cached rows.

## **Step 17 – Optional performance exercise**

Press Enter to stop the application.

Run the Step 9 command again, with the last argument changed from `1000000` to `5000000`. Use this only when the machine still has free memory. Five million rows use the same `id % 50000` pattern, so each remainder occurs 100 times and the category proportions stay the same. The counts are five times the one-million-row counts: LOW 1,000,100, MEDIUM 2,000,000, HIGH 1,999,900.

| Dataset size | UDF time | Built-in time | UDF / built-in |
| --- | --- | --- | --- |
| 1 million | | | |
| 5 million | | | |

## **Step 18 – Production practices**

| Practice | Why it matters |
| --- | --- |
| Prefer a built-in expression | Catalyst can see the rule |
| Handle null inputs | A null unboxed to a primitive fails the task |
| Keep the function deterministic | Retries must return the same answer for the same input |
| Do not call a remote service inside the UDF | One call per row dominates the job |
| Avoid building objects you do not need | Extra allocations increase GC time |
| Do not rely on side effects | Spark can rerun a task |
| Declare the return type | The SQL schema stays stable |
| Compare equal results before comparing time | A faster wrong answer is not an optimization |
| Measure a representative volume | A tiny sample hides call overhead and can also hide it in the other direction |

## **Lab 06 – Completion checklist**

- [ ] `classify_risk` and `calculate_fee` were registered.
- [ ] The DataFrame results and the SQL results match the eight-row table.
- [ ] TXN006 and TXN007 are `INVALID`, and their fees are null.
- [ ] The program printed `SQL UDF Validation: PASSED` and `Sample Validation: PASSED`.
- [ ] The UDF plan shows `classify_risk` and the built-in plan shows `CASE WHEN`.
- [ ] The one-million-row counts are HIGH 399980, LOW 200020, and MEDIUM 400000.
- [ ] The program printed `Output Validation: PASSED`.
- [ ] You recorded both average times and inspected the SQL and Storage tabs.
- [ ] You can state when a built-in expression is the better default.

## **If a step fails**

Use [Troubleshooting, commands, and assessment](appendix-troubleshooting-commands-and-assessment.md). A `UDF` argument-type error usually means the SQL column is not a bigint. This program's generated `amount` is a long, which matches `UDF1<Long, String>`.
