package ca.uqac.ai;

import org.apache.spark.ml.Pipeline;
import org.apache.spark.ml.PipelineModel;
import org.apache.spark.ml.PipelineStage;
import org.apache.spark.ml.classification.DecisionTreeClassifier;
import org.apache.spark.ml.evaluation.MulticlassClassificationEvaluator;
import org.apache.spark.ml.feature.StringIndexer;
import org.apache.spark.ml.param.ParamMap;
import org.apache.spark.ml.tuning.CrossValidator;
import org.apache.spark.ml.tuning.CrossValidatorModel;
import org.apache.spark.ml.tuning.ParamGridBuilder;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;


public class ModelTrainer {

    public PipelineModel train(Dataset<Row> train) {

        // 1) Indexer le label (string -> double)
        StringIndexer labelIndexer = new StringIndexer()
                .setInputCol(AppConfig.MAIN_LABEL)     // "label"
                .setOutputCol("label_indexed")
                .setHandleInvalid("keep");

        // 2) Classifieur DecisionTree sur features + label_indexed
        DecisionTreeClassifier dt = new DecisionTreeClassifier()
                .setFeaturesCol(AppConfig.FEATURES_COL)  // "features"
                .setLabelCol("label_indexed")
                .setMaxDepth(10)
                .setMaxBins(512);

        // 3) Pipeline : [indexer, dt]
        Pipeline pipeline = new Pipeline()
                .setStages(new PipelineStage[] {
                        labelIndexer,
                        dt
                });

        // 4) Grille d’hyperparamètres (exemple simple)
        ParamMap[] grid = new ParamGridBuilder()
                .addGrid(dt.maxDepth(), new int[] {6, 10, 14})
                .build();

        // 5) Évaluateur (accuracy)
        MulticlassClassificationEvaluator evaluator = new MulticlassClassificationEvaluator()
                .setLabelCol("label_indexed")
                .setPredictionCol(AppConfig.PREDICTION_COL) // "prediction"
                .setMetricName("accuracy");

        // 6) CrossValidator avec 3 folds
        CrossValidator cv = new CrossValidator()
                .setEstimator(pipeline)
                .setEstimatorParamMaps(grid)
                .setEvaluator(evaluator)
                .setNumFolds(3);

        // 7) Entraînement
        CrossValidatorModel cvModel = cv.fit(train);

        // Le meilleur modèle est un PipelineModel
        return (PipelineModel) cvModel.bestModel();
    }

    public void evaluate(PipelineModel model, Dataset<Row> test) {
        // Le pipeline contient déjà le StringIndexer,
        // donc on peut lui donner le test avec "label" string.
        Dataset<Row> preds = model.transform(test);

        MulticlassClassificationEvaluator evaluator = new MulticlassClassificationEvaluator()
                .setLabelCol("label_indexed")
                .setPredictionCol(AppConfig.PREDICTION_COL)
                .setMetricName("accuracy");

        double acc = evaluator.evaluate(preds);
        System.out.println("Test accuracy = " + acc);

        // Optionnel : afficher quelques prédictions
        preds.select("label", "label_indexed", "prediction", AppConfig.FEATURES_COL)
                .show(10, false);
    }
}
