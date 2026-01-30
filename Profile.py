
from functools import reduce
from pyspark.sql import functions as F
from pyspark.sql import types as T


INPUT_DIR = "/Volumes/workspace/data/files/"  

# CSV read options
READ_OPTS = {
    "header": "true",
    "inferSchema": "true",
   }


def list_csvs_databricks(input_dir):
   
    return [f.path for f in dbutils.fs.ls(input_dir) if f.path.lower().endswith(".csv")]

files =  list_csvs_databricks(INPUT_DIR)


def profile_csv(path):
    df = spark.read.options(**READ_OPTS).csv(path)

    row_count = df.count()
    cols = df.columns
    col_count = len(cols)

    null_exprs = [
        F.sum(
            F.when(F.col(c).isNull() | (F.col(c).cast("string") == ""), F.lit(1)).otherwise(F.lit(0))
        ).cast("long").alias(c)
        for c in cols
    ]
    nulls_row = df.agg(*null_exprs).first().asDict()

    # Column-level profiling rows
    col_rows = []
    for c, dtype in df.dtypes:
        nulls = int(nulls_row.get(c, 0) or 0)
        null_pct = (nulls / row_count) if row_count else None
        col_rows.append((path, c, dtype, row_count, nulls, null_pct))

    col_profile_df = spark.createDataFrame(
        col_rows,
        schema=T.StructType([
            T.StructField("file", T.StringType(), False),
            T.StructField("column", T.StringType(), False),
            T.StructField("inferred_type", T.StringType(), False),
            T.StructField("rows_in_file", T.LongType(), False),
            T.StructField("nulls_or_blanks", T.LongType(), False),
            T.StructField("null_pct", T.DoubleType(), True),
        ])
    )
    
    # File-level summary (including a compact type distribution string)
    type_counts = {}
    for _, dtype in df.dtypes:
        type_counts[dtype] = type_counts.get(dtype, 0) + 1
    type_dist = ", ".join([f"{k}:{v}" for k, v in sorted(type_counts.items(), key=lambda x: x[0])])

    file_summary_df = spark.createDataFrame(
        [(path, row_count, col_count, type_dist, int(sum(nulls_row.values())))],
        schema=["file", "rows", "cols", "type_distribution", "null_cells"]
    )

    return file_summary_df, col_profile_df

summaries = []
col_profiles = []

for p in files:
    s_df, c_df = profile_csv(p)
    summaries.append(s_df)
    col_profiles.append(c_df)

file_summary = reduce(lambda a, b: a.unionByName(b), summaries)
column_profile = reduce(lambda a, b: a.unionByName(b), col_profiles)

# ====== VIEW RESULTS ======
display(file_summary.orderBy(F.desc("rows")))
display(column_profile.orderBy("file", F.desc("null_pct"), "column"))
