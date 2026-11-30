package it.polimi.nsds.spark.lab1.friends;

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
 * Implement an iterative algorithm that implements the transitive closure of friends
 * (people that are friends of friends of ... of my friends).
 *
 * Set the value of the flag useCache to see the effects of caching.
 */
public class FriendsComputation {
    private static final boolean useCache = true;

    public static void main(String[] args) throws IOException {

        // initialization
        final String master = args.length > 0 ? args[0] : "local[4]";
        final String filePath = args.length > 1 ? args[1] : "./";
        final String appName = useCache ? "FriendsCache" : "FriendsNoCache";

        final SparkSession spark = SparkSession
                .builder()
                .master(master)
                .appName(appName)
                .getOrCreate();
        spark.sparkContext().setLogLevel("ERROR");


        // data structures
        final List<StructField> fields = new ArrayList<>();
        fields.add(DataTypes.createStructField("person", DataTypes.StringType, false));
        fields.add(DataTypes.createStructField("friend", DataTypes.StringType, false));
        final StructType schema = DataTypes.createStructType(fields);


        // data sets
        final Dataset<Row> input = spark
                .read()
                .option("header", "false")
                .option("delimiter", ",")
                .schema(schema)
                .csv(filePath + "files/friends/friends.csv");

        if (useCache) input.cache();



        // transitive closure
        Dataset<Row> closure = input.distinct();
        if (useCache) closure.cache();
        Dataset<Row> next = closure;
        if (useCache) next.cache();

        long count = closure.count();
        long nextCount = 0;


        // stop if no new entries were found
        while (nextCount != count) {
            count = nextCount;

            final Dataset<Row> newFriends = closure.as("c")
                    .join(input.as("i"), col("c.friend").equalTo(col("i.person")))
                    .select(col("c.person").as("person"), col("i.friend").as("friend"));

            next = closure.union(newFriends).distinct();
            nextCount = next.count();

            if (useCache) {
                next.cache();
                closure.unpersist();
            }

            closure = next;
        }

        closure.orderBy("person", "friend").show();



        if (useCache) {
            closure.unpersist();
            input.unpersist();
        }

        spark.close();
    }
}
