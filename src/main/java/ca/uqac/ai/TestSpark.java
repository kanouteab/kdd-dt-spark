package ca.uqac.ai;

import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

public class TestSpark {
    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder()
                .appName("TestSparkLocal")
                .master("local[*]")
                .config("spark.ui.port", "4045")  // pour éviter les conflits de port
                .getOrCreate();

        System.out.println("Spark version = " + spark.version());

        Dataset<Row> df = spark.range(1, 11).toDF("nombre");
        df.show();

        spark.stop();
    }
}
