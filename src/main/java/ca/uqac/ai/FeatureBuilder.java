package ca.uqac.ai;

import org.apache.spark.ml.Pipeline;
import org.apache.spark.ml.PipelineModel;
import org.apache.spark.ml.PipelineStage;
import org.apache.spark.ml.feature.StringIndexer;
import org.apache.spark.ml.feature.VectorAssembler;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;

public class FeatureBuilder {

    public Dataset<Row> prepare(Dataset<Row> df) {

        // 1) Indexers pour les 3 colonnes catégorielles
        StringIndexer protocolIdx = new StringIndexer()
                .setInputCol(AppConfig.COL_PROTOCOL)
                .setOutputCol(AppConfig.COL_PROTOCOL_IDX)
                .setHandleInvalid("keep");

        StringIndexer serviceIdx = new StringIndexer()
                .setInputCol(AppConfig.COL_SERVICE)
                .setOutputCol(AppConfig.COL_SERVICE_IDX)
                .setHandleInvalid("keep");

        StringIndexer flagIdx = new StringIndexer()
                .setInputCol(AppConfig.COL_FLAG)
                .setOutputCol(AppConfig.COL_FLAG_IDX)
                .setHandleInvalid("keep");

        // 2) Assembler : colonnes indexées + numériques
        VectorAssembler assembler = new VectorAssembler()
                .setInputCols(AppConfig.FEATURE_COLS)
                .setOutputCol(AppConfig.FEATURES_COL);

        // 3) Pipeline
        Pipeline pipeline = new Pipeline().setStages(new PipelineStage[] {
                protocolIdx,
                serviceIdx,
                flagIdx,
                assembler
        });

        PipelineModel model = pipeline.fit(df);
        Dataset<Row> out = model.transform(df);

        // On garde au minimum label + features
        return out.select(
                AppConfig.MAIN_LABEL,
                AppConfig.FEATURES_COL
        );
    }
}
