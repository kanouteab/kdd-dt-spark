package ca.uqac.ai;

import org.apache.spark.ml.Pipeline;
import org.apache.spark.ml.PipelineModel;
import org.apache.spark.ml.PipelineStage;
import org.apache.spark.ml.classification.DecisionTreeClassifier;
import org.apache.spark.ml.feature.StringIndexer;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.Locale;

public class BenchmarkRunner {


    //  SCENARIO 0 : temps d'entraînement sur tout le dataset
    public static void runBenchmark(Dataset<Row> prepared) {
        Dataset<Row> df = prepared.select("features", "label").cache();
        long rows = df.count();
        System.out.println("Rows used = " + rows);

        long dtMs = timeMs(() -> {
            PipelineModel model = buildPipeline(10).fit(df);
            // model.transform(df).show(5, false); // optionnel
        });

        System.out.println("Benchmark (DecisionTree.fit) = " + dtMs + " ms");
    }

    //  SCENARIO 1 : variation par fraction

    public static void runCurvesCSV(Dataset<Row> prepared, SparkSession spark) {
        Dataset<Row> df = prepared.select("features", "label").cache();
        long totalRows = df.count();
        System.out.println("Rows used = " + totalRows);

        double[] fractions = {0.10, 0.20, 0.40, 0.60, 0.80, 1.00};

        String outPath = "target/benchmarks.csv";

        try (BufferedWriter w = Files.newBufferedWriter(
                Paths.get(outPath),
                StandardCharsets.UTF_8)) {

            w.write("fraction,rows,fit_ms\n");

            for (double frac : fractions) {
                Dataset<Row> sample = df.sample(false, frac, 1234L).cache();
                long rows = sample.count();

                long ms = timeMs(() -> {
                    PipelineModel model = buildPipeline(10).fit(sample);
                });

                // Console (style FR)
                System.out.printf(Locale.FRANCE,
                        "fraction=%.2f | rows=%d | fit=%d ms%n",
                        frac, rows, ms);

                // CSV (style US -> point décimal)
                w.write(String.format(Locale.US, "%.2f,%d,%d%n", frac, rows, ms));
            }
        } catch (IOException e) {
            throw new RuntimeException("Erreur écriture " + outPath, e);
        }

        System.out.println();
        System.out.println(" Fichier généré : " + outPath);
        System.out.println("on ouvre-le dans Excel ou Python et trace y=fit_ms en fonction de x=rows.");
    }

    //  SCENARIO 2 : duplication du dataset (1x, 2x, 3x, 4x)
    //  -> écrit target/benchmarks_dup.csv

    public static void runDuplicationScenario(Dataset<Row> prepared, SparkSession spark) {
        Dataset<Row> base = prepared.select("features", "label").cache();
        long baseRows = base.count();
        System.out.println("Base rows = " + baseRows);

        double[] factors = {1.0, 2.0, 3.0, 4.0};
        String outPath = "target/benchmarks_dup.csv";

        try (BufferedWriter w = Files.newBufferedWriter(
                Paths.get(outPath),
                StandardCharsets.UTF_8)) {

            w.write("factor,rows,fit_ms\n");

            for (double f : factors) {
                Dataset<Row> dfScaled = duplicate(base, f).cache();
                long rows = dfScaled.count();

                long ms = timeMs(() -> {
                    PipelineModel model = buildPipeline(10).fit(dfScaled);
                });

                System.out.printf(Locale.FRANCE,
                        "factor=%.1f | rows=%d | fit=%d ms%n",
                        f, rows, ms);

                w.write(String.format(Locale.US, "%.1f,%d,%d%n", f, rows, ms));
            }
        } catch (IOException e) {
            throw new RuntimeException("Erreur écriture " + outPath, e);
        }

        System.out.println();
        System.out.println(" Fichier généré (duplication) : " + outPath);
    }

    // Duplication simple : factor=1 -> dataset original,
    // factor=2 -> 2x, factor=3 -> 3x, etc.
    private static Dataset<Row> duplicate(Dataset<Row> df, double factor) {
        int n = (int) Math.round(factor);
        if (n <= 1) {
            return df;
        }
        Dataset<Row> acc = df;
        for (int i = 1; i < n; i++) {
            acc = acc.union(df);
        }
        return acc;
    }

    //  SCENARIO 3 : variation de la profondeur maxDepth
    //  (complexité du modèle) sur le dataset complet
    //  -> écrit target/benchmarks_depth.csv
    public static void runDepthScenario(Dataset<Row> prepared, SparkSession spark) {
        Dataset<Row> df = prepared.select("features", "label").cache();
        long rows = df.count();
        System.out.println("Rows used = " + rows);

        int[] depths = {2, 4, 6, 8, 10, 12};
        String outPath = "target/benchmarks_depth.csv";

        try (BufferedWriter w = Files.newBufferedWriter(
                Paths.get(outPath),
                StandardCharsets.UTF_8)) {

            w.write("maxDepth,rows,fit_ms\n");

            for (int depth : depths) {
                long ms = timeMs(() -> {
                    PipelineModel model = buildPipeline(depth).fit(df);
                });

                System.out.printf(
                        "maxDepth=%d | rows=%d | fit=%d ms%n",
                        depth, rows, ms
                );

                w.write(String.format(Locale.US, "%d,%d,%d%n", depth, rows, ms));
            }
        } catch (IOException e) {
            throw new RuntimeException("Erreur écriture " + outPath, e);
        }

        System.out.println();
        System.out.println("Fichier généré (profondeur) : " + outPath);
    }

    //  Méthodes utilitaires communes
    //========================================================

    // Pipeline "label_indexed -> DecisionTree(features)"
    private static Pipeline buildPipeline(int maxDepth) {
        StringIndexer labelIndexer = new StringIndexer()
                .setInputCol("label")
                .setOutputCol("label_indexed")
                .setHandleInvalid("keep");

        DecisionTreeClassifier dt = new DecisionTreeClassifier()
                .setLabelCol("label_indexed")
                .setFeaturesCol("features")
                .setMaxDepth(maxDepth)
                .setMaxBins(512);  // >= nb catégories de "service"

        return new Pipeline().setStages(new PipelineStage[]{
                labelIndexer, dt
        });
    }

    @FunctionalInterface
    interface ThrowingRunnable {
        void run() throws Exception;
    }

    private static long timeMs(ThrowingRunnable r) {
        long t0 = System.nanoTime();
        try {
            r.run();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
        return (System.nanoTime() - t0) / 1_000_000L;
    }
}
