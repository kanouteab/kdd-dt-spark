package ca.uqac.ai;

import org.apache.spark.sql.SparkSession;

public class SparkProvider {

    private static SparkSession spark;

    public static SparkSession get() {
        if (spark == null) {
            spark = SparkSession.builder()
                    .appName("KDDCup99-DT-Modulaire")
                    .master("local[*]")          // enlève sur le cluster
                    .config("spark.ui.port", "4046")
                    .getOrCreate();
            spark.sparkContext().setLogLevel("ERROR");
        }
        return spark;
    }

    public static void stop() {
        if (spark != null) spark.stop();
    }
}
