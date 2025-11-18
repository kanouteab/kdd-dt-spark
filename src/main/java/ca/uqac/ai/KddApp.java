package ca.uqac.ai;

import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

public class KddApp {

    public static void main(String[] args) {

        // 1) Config Windows/Hadoop (inoffensif sur Linux)
        System.setProperty("hadoop.home.dir", "C:/hadoop");
        System.setProperty("HADOOP_USER_NAME", "root");

        // 2) Détermination automatique du chemin CSV
        String csvPath;
        if (args.length >= 1) {
            csvPath = args[0];
            System.out.println("CSV fourni en argument : " + csvPath);
        } else {
            csvPath = AppConfig.DEFAULT_CSV_PATH;
            System.out.println("CSV par défaut (local) : " + csvPath);
        }

        // 3) Chargement du dataset
        DataLoader loader = new DataLoader();
        Dataset<Row> raw = loader.load(csvPath);

        // 4) Features
        FeatureBuilder fb = new FeatureBuilder();
        Dataset<Row> prepared = fb.prepare(raw);

        // 5) Train/test split
        Dataset<Row>[] splits = prepared.randomSplit(new double[]{0.7, 0.3}, 1234L);
        Dataset<Row> train = splits[0];
        Dataset<Row> test  = splits[1];

        System.out.println("Train = " + train.count() + " | Test = " + test.count());

        // 6) Train + Eval
        ModelTrainer trainer = new ModelTrainer();
        var model = trainer.train(train);
        trainer.evaluate(model, test);

        // 7) Benchmarks (local + cluster)
        BenchmarkRunner.runBenchmark(prepared);
        BenchmarkRunner.runCurvesCSV(prepared, SparkProvider.get());
        BenchmarkRunner.runDuplicationScenario(prepared, SparkProvider.get());
        BenchmarkRunner.runDepthScenario(prepared, SparkProvider.get());

        // 8) Stop Spark
        SparkProvider.stop();
    }
}
