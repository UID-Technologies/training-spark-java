# Lab 05 – Introduction to Apache Spark Structured Streaming

| | |
| --- | --- |
| Duration | 45 minutes |
| Level | Intermediate |
| Domain | Real-time banking transaction processing |
| Prerequisite | Lab 00 cluster running. No class or data file from another lab is required |
| Technologies | Java, Structured Streaming, JSON file source |
| Java class | `StructuredStreamingIntroLab.java` |

## **Description**

Branch systems drop payment files onto a landing directory. The job must pick up each new file, reject invalid amounts, mark high-value payments, add a 1% processing fee, and print the accepted payments. It must not reprint a file it has already consumed.

The fee in this lab is 1% of the amount for every accepted payment. Lab 06 uses a different fee table. Use only the rule in the lab you are running.

This lab is the best starting point if you are teaching Structured Streaming before stateful aggregation. It does not depend on Lab 04.

## **Learning outcomes**

- Contrast a bounded `read()` with a streaming `readStream()`.
- Explain a micro-batch and a processing-time trigger.
- Land JSON files so both the driver and the executors can read them.
- Show that a second file produces a new batch and does not reprint the first file.
- Find the query, the input counts, and the checkpoint in the Spark UI and on disk.

## **Files this lab creates**

- `src/main/java/com/training/spark/StructuredStreamingIntroLab.java`
- `data/streaming/transactions-001.json`
- `data/streaming/transactions-002.json`

The running query reads copies of those files inside the containers, at `file:///tmp/banking-stream/input`.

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
4. Open http://localhost:8080 and confirm two alive workers.
5. Stop any application still using port 4040.

If the cluster does not exist, complete [Lab 00](00-setup-apache-spark-standalone-cluster.md) first.

## **1. Understand Structured Streaming**

### **1.1 Batch processing vs. stream processing**

A batch job reads a finite dataset, writes a result, and exits. A midnight revenue report is a batch job. Structured Streaming keeps a query running and processes data as it arrives.

| Characteristic | Batch processing | Structured Streaming |
| --- | --- | --- |
| Data | Bounded | Unbounded, or bounded but still unread |
| Execution | Starts and finishes | Runs until you stop it, or until a one-time trigger finishes |
| Read API | `read()` | `readStream()` |
| Write API | `write()` | `writeStream()` |
| Trigger | A schedule outside Spark, or one application run | A streaming trigger |
| Example | Daily revenue report | Continuous payment monitoring |

### **1.2 How a micro-batch query is laid out**

```text
JSON files on each node
        |
        v
Driver lists new files and plans a micro-batch
        |
        v
Executors read the file partitions, filter, and add columns
        |
        v
Console sink prints the new rows
        |
        v
Driver records progress in the checkpoint
```

The driver and the executors are different containers in this cluster. A file that exists only in `spark-client` can be listed by the driver and then fail when a worker tries to open it. Step 10 puts the same file on all three containers before the driver is allowed to see it.

### **1.3 What is a micro-batch?**

The default Structured Streaming engine does not start a separate Spark job for every payment. It takes the data available at each trigger and runs a small batch.

This lab uses a processing-time trigger of 5 seconds. That is a target pause between batches when the previous batch has finished. It is not a promise that every batch finishes in 5 seconds. If a batch runs longer than the trigger interval, the next batch starts late and the query falls behind the input.

### **1.4 Streaming output modes**

| Output mode | Meaning |
| --- | --- |
| Append | Emit rows that are new results |
| Update | Emit rows that changed in this trigger |
| Complete | Emit the whole result table, for aggregations that support it |

This lab only adds columns and filters rows, so `append` is the correct mode. Each accepted payment is emitted once.

## **2. Business scenario**

You are the engineer for a pipeline that:

- reads each new transaction file
- drops rows with a missing transaction id, a negative amount, or a zero amount
- labels an amount above ₹10,000 as `HIGH_VALUE`, and every other accepted amount as `NORMAL`
- computes a processing fee of 1% of the amount, rounded to two decimal places
- adds the time the row was processed

## **Step 1 – Start and verify the Spark cluster**

```
cd $HOME\spark-java-training
```

```
docker compose up -d
```

```
docker compose ps
```

Open http://localhost:8080 and confirm both workers are alive.

## **Step 2 – Prepare the streaming input directories**

`/workspace` is mounted into `spark-client` only. The workers cannot see `data/streaming` on your Windows disk. This lab copies each completed file into all three containers, at the same absolute path, and does not change `compose.yaml`.

Create the landing directory in each container:

```
docker compose exec spark-client mkdir -p /tmp/banking-stream/input
```

```
docker compose exec spark-worker-1 mkdir -p /tmp/banking-stream/input
```

```
docker compose exec spark-worker-2 mkdir -p /tmp/banking-stream/input
```

Create the Windows staging folder:

```
New-Item -ItemType Directory -Force -Path "data/streaming"
```

A production pipeline would use shared storage or object storage. Copying files into each container is only for this exercise, and it makes the separate filesystems visible.

## **Step 3 – Create the Java streaming application**

Create `src/main/java/com/training/spark/StructuredStreamingIntroLab.java` and paste:

```java
package com.training.spark;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.streaming.StreamingQuery;
import org.apache.spark.sql.streaming.Trigger;

import java.util.UUID;

import static org.apache.spark.sql.functions.*;

public class StructuredStreamingIntroLab {

    public static void main(String[] args)
            throws Exception {

        SparkSession spark = SparkSession.builder()
                .appName("Banking-Structured-Streaming")
                .getOrCreate();

        spark.sparkContext().setLogLevel("WARN");

        StreamingQuery query = null;

        try {

            StructType schema = new StructType()
                    .add(
                        "transaction_id",
                        DataTypes.StringType
                    )
                    .add(
                        "customer_id",
                        DataTypes.StringType
                    )
                    .add(
                        "amount",
                        DataTypes.LongType
                    )
                    .add(
                        "transaction_type",
                        DataTypes.StringType
                    );

            Dataset<Row> transactions = spark
                    .readStream()
                    .schema(schema)
                    .format("json")
                    .option("maxFilesPerTrigger", 1)
                    .load(
                        "file:///tmp/banking-stream/input"
                    );

            System.out.println(
                "Is Streaming: "
                + transactions.isStreaming()
            );

            transactions.printSchema();

            Dataset<Row> processed = transactions
                    .filter(
                        col("transaction_id").isNotNull()
                        .and(
                            col("amount").gt(0)
                        )
                    )
                    .withColumn(
                        "risk_status",
                        when(
                            col("amount").gt(10000),
                            lit("HIGH_VALUE")
                        ).otherwise(lit("NORMAL"))
                    )
                    .withColumn(
                        "processing_fee",
                        round(
                            col("amount").multiply(0.01),
                            2
                        )
                    )
                    .withColumn(
                        "processed_at",
                        current_timestamp()
                    );

            processed.explain(true);

            String checkpoint =
                    "/tmp/banking-stream/checkpoint-"
                    + UUID.randomUUID();

            System.out.println(
                    "Checkpoint: " + checkpoint);

            query = processed
                    .writeStream()
                    .queryName("banking_file_stream")
                    .format("console")
                    .outputMode("append")
                    .option("truncate", false)
                    .option("numRows", 100)
                    .option(
                        "checkpointLocation",
                        checkpoint
                    )
                    .trigger(
                        Trigger.ProcessingTime(
                            "5 seconds")
                    )
                    .start();

            System.out.println(
                "Streaming pipeline is running."
            );

            System.out.println(
                "Waiting for transaction files..."
            );

            System.out.println(
                "Open http://localhost:4040"
            );

            query.awaitTermination();

        } finally {

            if (query != null && query.isActive()) {
                query.stop();
            }

            spark.stop();
        }
    }
}
```

Save the file.

This query is stateless, so the checkpoint stores source progress. The driver in `spark-client` writes that checkpoint under `/tmp`. The workers still have to open the JSON files, which is why Step 10 copies the files to the workers first.

Every launch creates a new checkpoint id. Restarting this program can read files that are still in the input directory. That is intentional for a classroom rerun. It is not how a production query is restarted.

The console sink is for debugging. It is not an exactly-once production destination.

## **Step 4 – Understand the schema definition**

```java
StructType schema = new StructType()
        .add("transaction_id", DataTypes.StringType)
        .add("customer_id", DataTypes.StringType)
        .add("amount", DataTypes.LongType)
        .add("transaction_type", DataTypes.StringType);
```

A file stream needs an explicit schema. Spark does not infer a new schema every time a file arrives, because a later file could disagree with an earlier one. `amount` is a long, so the JSON numbers in this lab must be whole numbers.

## **Step 5 – Understand the streaming reader**

```java
spark.readStream()
     .schema(schema)
     .format("json")
     .option("maxFilesPerTrigger", 1)
     .load("file:///tmp/banking-stream/input");
```

The driver lists new files under that directory. `maxFilesPerTrigger` tells this query to take at most one new file per trigger. With the files delivered one at a time, each file becomes its own micro-batch.

## **Step 6 – Understand the transformations**

| Transformation | Business purpose |
| --- | --- |
| `filter()` | Keep a row only when `transaction_id` is present and `amount` is greater than 0 |
| `when().otherwise()` | `HIGH_VALUE` when amount is greater than 10,000, otherwise `NORMAL` |
| `multiply(0.01)` | 1% processing fee |
| `round(..., 2)` | Two decimal places |
| `current_timestamp()` | Time the row was processed in this batch |

These transformations do not keep per-customer state. An amount of exactly 10,000 would be `NORMAL`. The sample files do not contain that boundary.

## **Step 7 – Build the application**

```
docker compose run --rm maven mvn package -DskipTests
```

Expected:

```text
[INFO] BUILD SUCCESS
```

## **Step 8 – Start the Structured Streaming application**

Paste this as one line. Leave the terminal open. This program does not wait for Enter. It runs until you stop it in Step 17.

```
docker compose exec spark-client /opt/spark/bin/spark-submit --class com.training.spark.StructuredStreamingIntroLab --master spark://spark-master:7077 --deploy-mode client --driver-memory 1g --executor-memory 1g --executor-cores 2 --total-executor-cores 4 --conf spark.driver.host=spark-client --conf spark.driver.bindAddress=0.0.0.0 --conf spark.ui.port=4040 --conf spark.sql.shuffle.partitions=4 /workspace/target/spark-java-training.jar
```

Expected:

```text
Is Streaming: true

Streaming pipeline is running.
Waiting for transaction files...
Open http://localhost:4040
```

Empty batches before the first file are normal. Keep this terminal open and use a second terminal for the file copies.

## **Step 9 – Create the first transaction file**

In `data/streaming`, create `transactions-001.json`. Save it as UTF-8 without a byte-order mark. Put one JSON object on each line. Do not wrap the lines in a JSON array, and do not add commas between lines.

```json
{"transaction_id":"TXN001","customer_id":"C101","amount":5000,"transaction_type":"UPI"}
{"transaction_id":"TXN002","customer_id":"C102","amount":15000,"transaction_type":"CARD"}
{"transaction_id":"TXN003","customer_id":"C101","amount":25000,"transaction_type":"NEFT"}
{"transaction_id":"TXN004","customer_id":"C103","amount":8000,"transaction_type":"UPI"}
{"transaction_id":"TXN005","customer_id":"C104","amount":-500,"transaction_type":"CARD"}
```

## **Step 10 – Deliver the first file**

Run these commands from `spark-java-training`, in this order. The workers receive the file before the driver is allowed to list it.

Copy to both workers:

```
docker cp data/streaming/transactions-001.json spark-worker-1:/tmp/banking-stream/input/transactions-001.json
```

```
docker cp data/streaming/transactions-001.json spark-worker-2:/tmp/banking-stream/input/transactions-001.json
```

Stage it outside the driver's watched directory, then move the completed file into that directory:

```
docker cp data/streaming/transactions-001.json spark-client:/tmp/banking-stream/transactions-001.json
```

```
docker compose exec spark-client mv /tmp/banking-stream/transactions-001.json /tmp/banking-stream/input/transactions-001.json
```

Confirm all three containers have the file:

```
docker compose exec spark-client ls -l /tmp/banking-stream/input
```

```
docker compose exec spark-worker-1 ls -l /tmp/banking-stream/input
```

```
docker compose exec spark-worker-2 ls -l /tmp/banking-stream/input
```

Each listing must show `transactions-001.json`. The next trigger should process it.

## **Step 11 – Verify the first micro-batch**

The batch should print four rows. TXN005 is absent because the amount is negative. `processed_at` is the processing time, so the clock value will not match a sample from another run. The fee is 1% of the amount. The console may print `50.0` rather than `50.00`.

| Transaction | Amount | Risk status | Fee |
| --- | --- | --- | --- |
| TXN001 | 5000 | NORMAL | 50 |
| TXN002 | 15000 | HIGH_VALUE | 150 |
| TXN003 | 25000 | HIGH_VALUE | 250 |
| TXN004 | 8000 | NORMAL | 80 |

The input file had 5 records. The batch's input count on the Structured Streaming tab can show 5, while the console shows 4, because the filter runs after the source read.

## **Step 12 – Generate a second transaction file**

Create `data/streaming/transactions-002.json` in the same UTF-8, one-object-per-line form:

```json
{"transaction_id":"TXN006","customer_id":"C101","amount":45000,"transaction_type":"RTGS"}
{"transaction_id":"TXN007","customer_id":"C102","amount":7000,"transaction_type":"UPI"}
{"transaction_id":"TXN008","customer_id":"C103","amount":12000,"transaction_type":"CARD"}
{"transaction_id":"TXN009","customer_id":"C104","amount":0,"transaction_type":"UPI"}
```

Deliver it with the same order as Step 10. Do not restart the query.

```
docker cp data/streaming/transactions-002.json spark-worker-1:/tmp/banking-stream/input/transactions-002.json
```

```
docker cp data/streaming/transactions-002.json spark-worker-2:/tmp/banking-stream/input/transactions-002.json
```

```
docker cp data/streaming/transactions-002.json spark-client:/tmp/banking-stream/transactions-002.json
```

```
docker compose exec spark-client mv /tmp/banking-stream/transactions-002.json /tmp/banking-stream/input/transactions-002.json
```

## **Step 13 – Verify the second micro-batch**

| Transaction | Amount | Risk status | Fee |
| --- | --- | --- | --- |
| TXN006 | 45000 | HIGH_VALUE | 450 |
| TXN007 | 7000 | NORMAL | 70 |
| TXN008 | 12000 | HIGH_VALUE | 120 |

TXN009 is removed because the amount is 0. The filter is `amount > 0`, so zero and negative amounts both fail.

TXN001 through TXN004 must not be printed again just because a new file arrived. Append mode plus the source checkpoint is what prevents that. If they appear again, the query was restarted onto a new checkpoint while the old files were still in the input directory.

## **Step 14 – Inspect Structured Streaming UI**

Open http://localhost:4040. Select **Structured Streaming** and open `banking_file_stream`.

| Batch | Input rows from the file | Rows printed |
| --- | --- | --- |
| First file | 5 | 4 |
| Second file | 4 | 3 |
| Both files | 9 | 7 |

Empty triggers between the files are normal. Also read input rate, process rate, and batch duration.

There may be a trigger that sees both files if the second file was moved in before the first file's trigger. `maxFilesPerTrigger` is 1, so those files should still be processed as separate batches. The combined business totals in Step 16 do not depend on which trigger number printed them.

## **Step 15 – Understand checkpointing**

In the second terminal:

```
docker compose exec spark-client ls -l /tmp/banking-stream
```

You should see `input` and a `checkpoint-<uuid>` directory. The checkpoint contains query metadata, source offsets, and commit records. A later launch that is given the same checkpoint path can skip files already committed.

This program puts a new UUID in the path on every launch, so it will not resume the previous checkpoint. The console sink also does not provide end-to-end exactly-once delivery. Use it to see rows, not as proof of a production guarantee.

## **Step 16 – Validate the business results**

Add the seven accepted amounts:

```text
5000 + 15000 + 25000 + 8000 + 45000 + 7000 + 12000 = 117000
```

The fee is 1% of each accepted amount, so the fees add up to 1,170.

| Metric | Expected |
| --- | --- |
| Input files | 2 |
| Input transactions | 9 |
| Rejected transactions | 2 (TXN005 and TXN009) |
| Accepted transactions | 7 |
| HIGH_VALUE | 4 (TXN002, TXN003, TXN006, TXN008) |
| NORMAL | 3 (TXN001, TXN004, TXN007) |
| Total accepted amount | 117,000 |
| Total processing fees | 1,170 |

## **Step 17 – Stop the streaming application**

In the terminal that is running `spark-submit`, press Ctrl+C.

Confirm the cluster is still up:

```
docker compose ps
```

If http://localhost:4040 is still serving the query, stop the Java process from another terminal:

```
docker compose exec spark-client bash -c "pkill -f StructuredStreamingIntroLab"
```

## **Step 18 – Optional exercise**

Leave a new run of the application going, or continue the current run if you have not stopped it.

Create `data/streaming/transactions-003.json` with three payments and new transaction IDs. Make one amount negative or zero. Deliver the file with the Step 10 order. The query should print the two valid payments without a restart.

## **Step 19 – Reset the lab for another execution**

Stop the streaming application first. Then remove only the JSON files this lab copied:

```
docker compose exec spark-client bash -c "rm -f /tmp/banking-stream/input/transactions-*.json"
```

```
docker compose exec spark-worker-1 bash -c "rm -f /tmp/banking-stream/input/transactions-*.json"
```

```
docker compose exec spark-worker-2 bash -c "rm -f /tmp/banking-stream/input/transactions-*.json"
```

The Windows copies under `data/streaming` stay on disk. Delete those yourself if you want a clean folder. The next launch uses a new checkpoint, so old files left in the container input directory would be processed again.

## **Lab 05 – Completion checklist**

- [ ] The application printed `Is Streaming: true`.
- [ ] The first file produced four accepted rows, and TXN005 was absent.
- [ ] The second file produced three accepted rows, and TXN009 was absent.
- [ ] Rows from the first file were not printed again when the second file arrived.
- [ ] The Structured Streaming tab showed the query `banking_file_stream`.
- [ ] A checkpoint directory was listed under `/tmp/banking-stream`.
- [ ] The seven accepted amounts total 117,000 and the fees total 1,170.
- [ ] You can explain why the file had to be copied to the workers before the driver moved it into the input directory.

## **If a step fails**

Use [Troubleshooting, commands, and assessment](appendix-troubleshooting-commands-and-assessment.md). If the driver log says the file was not found on an executor, the worker copy is missing or was copied after the driver already discovered the file. Stop the query, run Step 19, start the query again, and repeat Step 10 in order.
