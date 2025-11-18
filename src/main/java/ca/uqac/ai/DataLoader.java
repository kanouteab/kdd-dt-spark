package ca.uqac.ai;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.regexp_replace;

public class DataLoader {

    public Dataset<Row> load(String path) {

        SparkSession spark = SparkProvider.get();

        System.out.println("Lecture du dataset : " + path);
        System.out.println("Working dir = " + System.getProperty("user.dir"));

        Dataset<Row> df = spark.read()
                .option("inferSchema", "true")
                .option("header", "false")
                .csv(path);

        System.out.println("Colonnes brutes = " + String.join(",", df.columns()));

        // 1) Renommer _c0, _c1, ... -> noms KDD canoniques
        String[] cols = df.columns();
        int n = Math.min(cols.length, AppConfig.KDD_COLUMNS.size());

        for (int i = 0; i < n; i++) {
            String from = cols[i];                       // _c0, _c1, ...
            String to   = AppConfig.KDD_COLUMNS.get(i);  // duration, protocol_type, ...
            if (!from.equals(to)) {
                df = df.withColumnRenamed(from, to);
            }
        }

        System.out.println();
        System.out.println("Schéma après renommage :");
        df.printSchema();

        // 2) Nettoyer le label : enlever le "." à la fin (normal. -> normal)
        df = df.withColumn(
                AppConfig.MAIN_LABEL,
                regexp_replace(col(AppConfig.MAIN_LABEL), "\\.", "")
        );

        // Petit aperçu
        df.select(
                AppConfig.COL_PROTOCOL,
                AppConfig.COL_SERVICE,
                AppConfig.COL_FLAG,
                AppConfig.MAIN_LABEL
        ).show(5, false);

        return df;
    }
}
