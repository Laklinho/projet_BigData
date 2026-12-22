import glob
import os

from pyspark.sql import SparkSession


def session(nom):
    jars = ",".join(sorted(glob.glob("/opt/jars/*.jar")))
    s = (SparkSession.builder.appName(nom)
         .master(os.environ.get("SPARK_MASTER", "local[2]"))
         .config("spark.jars", jars)
         .config("spark.driver.memory", os.environ.get("SPARK_MEMOIRE", "1g"))
         .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
         .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.databricks.delta.snapshotPartitions", "4")
         # 10000 par défaut : VACUUM lancerait des milliers de tâches vides
         .config("spark.sql.sources.parallelPartitionDiscovery.parallelism", "8")
         .config("spark.sql.warehouse.dir", "/tmp/entrepot")
         .config("spark.ui.enabled", "false")
         .config("spark.ui.showConsoleProgress", "false")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    return s
