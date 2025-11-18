package ca.uqac.ai;

import java.util.Arrays;
import java.util.List;

public class AppConfig {

    // == Fichier CSV par défaut ==
    // Local : On le pqsse selon l'emplacement du Datset
    // Sur le cluster : On passera le chemin en argument à KddApp, donc ce champ sera ignoré.
    public static final String DEFAULT_CSV_PATH =
            "C:\\Users\\ETS-MMS\\Downloads\\kdd\\kddcup.data_10_percent\\kddcup.data_10_percent.csv";

    // ====== Noms de colonnes brutes ======
    public static final String COL_PROTOCOL = "protocol_type";
    public static final String COL_SERVICE  = "service";
    public static final String COL_FLAG     = "flag";
    public static final String MAIN_LABEL   = "label";

    // === Noms de colonnes dérivées / pipeline ===
    public static final String COL_PROTOCOL_IDX = "protocol_type_indexed";
    public static final String COL_SERVICE_IDX  = "service_indexed";
    public static final String COL_FLAG_IDX     = "flag_indexed";

    public static final String FEATURES_COL    = "features";
    public static final String PREDICTION_COL  = "prediction";
    public static final String PROBABILITY_COL = "probability";


    // === Liste canonique KDD (ordre exact du CSV) ===
    public static final List<String> KDD_COLUMNS = Arrays.asList(
            "duration",
            "protocol_type",
            "service",
            "flag",
            "src_bytes",
            "dst_bytes",
            "land",
            "wrong_fragment",
            "urgent",
            "hot",
            "num_failed_logins",
            "logged_in",
            "num_compromised",
            "root_shell",
            "su_attempted",
            "num_root",
            "num_file_creations",
            "num_shells",
            "num_access_files",
            "num_outbound_cmds",
            "is_host_login",
            "is_guest_login",
            "count",
            "srv_count",
            "serror_rate",
            "srv_serror_rate",
            "rerror_rate",
            "srv_rerror_rate",
            "same_srv_rate",
            "diff_srv_rate",
            "srv_diff_host_rate",
            "dst_host_count",
            "dst_host_srv_count",
            "dst_host_same_srv_rate",
            "dst_host_diff_srv_rate",
            "dst_host_same_src_port_rate",
            "dst_host_srv_diff_host_rate",
            "dst_host_serror_rate",
            "dst_host_srv_serror_rate",
            "dst_host_rerror_rate",
            "dst_host_srv_rerror_rate",
            "label"
    );

    // ==== Colonnes numériques (toutes sauf les 3 catégorielles + label) ====
    public static List<String> numericColumns() {
        return Arrays.asList(
                "duration",
                "src_bytes",
                "dst_bytes",
                "land",
                "wrong_fragment",
                "urgent",
                "hot",
                "num_failed_logins",
                "logged_in",
                "num_compromised",
                "root_shell",
                "su_attempted",
                "num_root",
                "num_file_creations",
                "num_shells",
                "num_access_files",
                "num_outbound_cmds",
                "is_host_login",
                "is_guest_login",
                "count",
                "srv_count",
                "serror_rate",
                "srv_serror_rate",
                "rerror_rate",
                "srv_rerror_rate",
                "same_srv_rate",
                "diff_srv_rate",
                "srv_diff_host_rate",
                "dst_host_count",
                "dst_host_srv_count",
                "dst_host_same_srv_rate",
                "dst_host_diff_srv_rate",
                "dst_host_same_src_port_rate",
                "dst_host_srv_diff_host_rate",
                "dst_host_serror_rate",
                "dst_host_srv_serror_rate",
                "dst_host_rerror_rate",
                "dst_host_srv_rerror_rate"
        );
    }

    // ==== Colonnes d'entrée du VectorAssembler ====
    // -> 3 colonnes indexées + toutes les colonnes numériques
    public static final String[] FEATURE_COLS;

    static {
        String[] numeric = numericColumns().toArray(new String[0]);
        FEATURE_COLS = new String[3 + numeric.length];
        FEATURE_COLS[0] = COL_PROTOCOL_IDX;
        FEATURE_COLS[1] = COL_SERVICE_IDX;
        FEATURE_COLS[2] = COL_FLAG_IDX;
        System.arraycopy(numeric, 0, FEATURE_COLS, 3, numeric.length);
    }
}
