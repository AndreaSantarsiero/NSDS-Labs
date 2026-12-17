//package it.polimi.nsds.eval;
package it.polimi.nsds.spark.evaluation26;

/*
 * Group 38
 * Members: Andrea Santarsiero, Tanish Kumar, Mostafa Karimpoorfard
 */

import org.apache.spark.sql.*;
import org.apache.spark.sql.streaming.*;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

import java.util.ArrayList;
import java.util.List;

import static org.apache.spark.sql.functions.*;


public class NetworkAnalytics38 {

    public static void main(String[] args) throws Exception {

        // initialization
        SparkSession spark = SparkSession.builder()
                .config("spark.sql.shuffle.partitions", "4")
                .master("local[4]")
                .appName("NetworkAnalytics")
                .getOrCreate();

        spark.sparkContext().setLogLevel("ERROR");


        // Load static datasets
        Dataset<Row> links = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                //.csv("input/links.csv");
                .csv("files/evaluation26/links.csv");
        // Origin, Destination

        Dataset<Row> stations = spark.read()
                .option("header", "true")
                .option("inferSchema", "true")
                //.csv("input/stations.csv");
                .csv("files/evaluation26/stations.csv");
        // StationID, Line

        // Streaming source: entriesStream
        Dataset<Row> entriesStream = spark.readStream()
                .format("rate")
                .option("rowsPerSecond", 5)
                .load();


        // Map the "value" counter to station IDs and numbers of passengers
        entriesStream = entriesStream
                .select(
                        col("timestamp"),
                        when(col("value").mod(10).lt(3), lit("S02"))
                                .when(col("value").mod(10).equalTo(3), lit("S03"))
                                .when(col("value").mod(10).equalTo(4), lit("S06"))
                                .when(col("value").mod(10).equalTo(5), lit("S09"))
                                .when(col("value").mod(10).equalTo(6), lit("S10"))
                                .when(col("value").mod(10).equalTo(7), lit("S12"))
                                .when(col("value").mod(10).equalTo(8), lit("S16"))
                                .otherwise(lit("S19"))
                                .alias("StationID"),
                        (col("value").mod(5).plus(1)).alias("Passengers")       // 1-5 passengers
                );

        // Source station for the computation of the hops
        final String source = "S00";



        // ==========================================
        // Q1: Hops from the source station
        // ==========================================

        // query initialization: put (S00, 0) into hops
        int hopsToS00 = 0;
        Dataset<Row> hops = links
                .filter(col("Origin").equalTo("S00"))
                .select(col("Origin").as("StationID"))
                .distinct()
                .withColumn("HopsToS00", lit(hopsToS00));

        Dataset<Row> visitedStations = hops
                .select(col("StationID").as("VisitedID")).distinct();

        hops.cache();
        visitedStations.cache();
        Dataset<Row> nextHops = hops;
        Dataset<Row> nextVisitedStations = visitedStations;
        nextHops.cache();
        nextVisitedStations.cache();

        long count = hops.count();


        // stop if no new entries were found
        while(count > 0) {
            hopsToS00++;

            final Dataset<Row> newHops = hops
                    .filter(col("HopsToS00").equalTo(lit(hopsToS00-1)))
                    .join(links, hops.col("StationID").equalTo(links.col("Origin")))
                    .join(visitedStations, col("Destination").equalTo(visitedStations.col("VisitedID")), "left_anti")
                    .select(col("Destination").as("StationID"))
                    .withColumn("HopsToS00", lit(hopsToS00))
                    .distinct();

            final Dataset<Row> newVisitedStations = newHops
                    .select(col("StationID").as("VisitedID")).distinct();

            newHops.cache();
            newVisitedStations.cache();
            nextHops = hops.union(newHops).distinct();
            nextVisitedStations = visitedStations.union(newVisitedStations).distinct();
            count = newHops.count();
            newHops.unpersist();
            newVisitedStations.unpersist();

            nextHops.cache();
            nextVisitedStations.cache();
            hops.unpersist();
            visitedStations.unpersist();
            hops = nextHops;
            visitedStations = nextVisitedStations;
        }

        hops.orderBy("StationID", "HopsToS00").show();



        // ==========================================
        // Q2: Total and unreachable stations per line
        // ==========================================
        Dataset<Row> q2_1 = stations
                .groupBy(col("Line"))
                .agg(
                        count("*").as("totalStations")
                );

        Dataset<Row> not_q2_2 = stations
                .join(hops, "StationID")
                .groupBy(col("Line"))
                .agg(
                        count("*").as("reachableStations")
                );

        Dataset<Row> lineStats = q2_1
                .join(not_q2_2, "Line", "left")
                .withColumn("unreachableStations", col("totalStations").minus(coalesce(col("reachableStations"), lit(0))))
                .select(
                        col("Line"),
                        col("totalStations"),
                        col("unreachableStations")
                );

        lineStats.show();



        // ==========================================
        // Q3: Streaming window for hop distances
        // ==========================================
        Dataset<Row> numStationsPerHops = hops
                .groupBy(col("HopsToS00"))
                .agg(count("*").as("numStations"));
        numStationsPerHops.cache();
        numStationsPerHops.count();

        Dataset<Row> windowed = entriesStream
                .withWatermark("timestamp", "3600 seconds")
                .join(hops, "StationID")
                .join(numStationsPerHops, "HopsToS00")
                .groupBy(
                        window(col("timestamp"), "20 seconds", "5 seconds"),
                        col("HopsToS00"),
                        col("numStations")
                )
                .agg(
                        sum("Passengers").as("NumPassengers")
                );

        StreamingQuery q3 = windowed
                .select(
                        col("window"),
                        col("HopsToS00").as("hops"),
                        col("NumPassengers").as("passengers")
                )
                .writeStream()
                .outputMode("update")
                .format("console")
                .option("truncate", false)
                .start();



        // ==========================================
        // Q4: Average passengers per station
        // ==========================================
        Dataset<Row> avgPassengers = windowed
                .select(
                        col("window"),
                        col("HopsToS00").as("hops"),
                        col("NumPassengers").as("passengers"),
                        col("numStations")
                )
                .withColumn("avgPassengers", col("passengers").divide(col("numStations")));

        StreamingQuery q4 = avgPassengers
        .writeStream()
        .outputMode("update")
        .format("console")
        .option("truncate", false)
        .start();



        try {
            spark.streams().awaitAnyTermination();
        } catch (final StreamingQueryException e) {
            e.printStackTrace();
        }

        spark.close();
    }
}
