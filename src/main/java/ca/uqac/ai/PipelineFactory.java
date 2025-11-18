package ca.uqac.ai;

import org.apache.spark.ml.Pipeline;
import org.apache.spark.ml.PipelineStage;
import org.apache.spark.ml.classification.DecisionTreeClassifier;
// importe d'autres modèles si besoin

public class PipelineFactory {

    public static Pipeline decisionTree() {
        DecisionTreeClassifier dt = new DecisionTreeClassifier()
                .setFeaturesCol(AppConfig.FEATURES_COL)   // "features"
                .setLabelCol("label_indexed")             // label numérique déjà prêt
                .setPredictionCol(AppConfig.PREDICTION_COL)
                .setMaxDepth(10);

        return new Pipeline().setStages(new PipelineStage[] { dt });
    }

    // si tu as d’autres modèles, même logique:
    // - PAS d’assembler
    // - featuresCol = "features"
    // - labelCol = "label_indexed"
}
