package it.polimi.nsds.spark.lab1.bank;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;
import static org.apache.spark.sql.functions.*;


/**
 * Bank example
 *
 * Input: csv files with list of deposits and withdrawals, having the following
 * schema ("person: String, account: String, amount: Int)
 *
 * Queries
 * Q1. Print the total amount of withdrawals for each person
 * Q2. Print the person with the maximum total amount of withdrawals
 * Q3. Print all the accounts with a negative balance
 * Q4. Print all accounts in descending order of balance
 *
 * The code exemplifies the use of SQL primitives.  By setting the useCache variable,
 * one can see the differences when enabling/disabling cache.
 */
public class Bank {
    private static final boolean useCache = true;

    public static void main(String[] args) throws IOException {

        // initialization
        final String master = args.length > 0 ? args[0] : "local[4]";
        final String filePath = args.length > 1 ? args[1] : "./";
        final String appName = useCache ? "BankWithCache" : "BankNoCache";

        final SparkSession spark = SparkSession
                .builder()
                .master(master)
                .appName(appName)
                .getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");


        // data structures
        final List<StructField> mySchemaFields = new ArrayList<>();
        mySchemaFields.add(DataTypes.createStructField("person", DataTypes.StringType, true));
        mySchemaFields.add(DataTypes.createStructField("account", DataTypes.StringType, true));
        mySchemaFields.add(DataTypes.createStructField("amount", DataTypes.IntegerType, true));
        final StructType mySchema = DataTypes.createStructType(mySchemaFields);


        // data sets
        final Dataset<Row> deposits = spark
                .read()
                .option("header", "false")
                .option("delimiter", ",")
                .schema(mySchema)
                .csv(filePath + "files/bank/deposits.csv");

        final Dataset<Row> withdrawals = spark
                .read()
                .option("header", "false")
                .option("delimiter", ",")
                .schema(mySchema)
                .csv(filePath + "files/bank/withdrawals.csv");

        // Used in two different queries
        if (useCache) withdrawals.cache();



        // Q1. Total amount of withdrawals for each person
        System.out.println("Total amount of withdrawals for each person");
        final Dataset<Row> q1 = withdrawals
                .groupBy(withdrawals.col("person"))
                .sum("amount");

        if (useCache) q1.cache();
        q1.show();


        // Q2. Person with the maximum total amount of withdrawals
        System.out.println("Person with the maximum total amount of withdrawals");
        final Dataset<Row> maxTotal = q1.agg(max("totalWithdrawals").as("totalWithdrawals"));
        final Dataset<Row> q2 = q1.join(maxTotal, "totalWithdrawals");

        if (useCache) q2.cache();
        q2.show();


        // Q3 Accounts with negative balance
        System.out.println("Accounts with negative balance");
        final Dataset<Row> q3 = deposits
                .union(withdrawals.select(
                        col("person"),
                        col("account"),
                        col("amount").multiply(-1).as("amount")
                ))
                .groupBy(col("account"))
                .agg(
                        sum("amount").as("balance")
                )
                .filter(col("balance").lt(0));

        if  (useCache) q3.cache();
        q3.show();


        // Q4 Accounts in descending order of balance
        System.out.println("Accounts in descending order of balance");

        final Dataset<Row> q4 = deposits
                .union(withdrawals.select(
                        col("person"),
                        col("account"),
                        col("amount").multiply(-1).as("amount")
                ))
                .groupBy(col("account"))
                .agg(
                        sum("amount").as("balance")
                )
                .orderBy(col("balance").desc());

        if (useCache) q4.cache();
        q4.show();



        spark.close();
    }
}
