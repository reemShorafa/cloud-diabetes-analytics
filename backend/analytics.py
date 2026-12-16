
import math

from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.regression import LinearRegression
from pyspark.sql import functions as F

from backend.preparation import column, missing, numeric_columns


def _numeric_data(df, names):
    if not names or len(names) != len(set(names)):
        raise ValueError("Choose distinct numeric columns.")
    available = numeric_columns(df)
    if any(name not in available for name in names):
        raise ValueError("Choose existing numeric columns for this analysis.")
    return df.select(*[
        F.when(~missing(df.schema[name]), column(name).cast("double")).alias(f"x{i}")
        for i, name in enumerate(names)
    ]).na.drop()


def _vectors(df, features, target=None):
    if not features or isinstance(features, str):
        raise ValueError("Select at least one numeric feature.")
    names = list(features)
    if target is not None:
        names.append(target)
    data = _numeric_data(df, names)
    inputs = data.columns[:len(features)]
    if target is not None:
        data = data.withColumnRenamed(data.columns[-1], "label")
    return VectorAssembler(inputCols=inputs, outputCol="features").transform(data)


def supervised_learning(df, target, features):
    if not target or target in (features or []):
        raise ValueError("Choose a target separate from the features.")
    data = _vectors(df, features, target).select("features", "label").cache()
    try:
        total = data.count()
        if total < 4:
            raise ValueError("Regression needs at least four complete numeric rows.")
        train, test = data.randomSplit([0.8, 0.2], seed=42)
        training = train.count()
        if training < 2 or total - training < 2:
            # Keep a disjoint holdout even for very small datasets.
            training = total - 2
            train, test = data.limit(training), data.offset(training)
        if train.select("label").distinct().limit(2).count() < 2:
            raise ValueError("The training target is constant. Choose a varying target.")
        model = LinearRegression(maxIter=100).fit(train)
        predictions = model.transform(test)
        rmse = RegressionEvaluator(metricName="rmse").evaluate(predictions)
        r2 = RegressionEvaluator(metricName="r2").evaluate(predictions)
        if not math.isfinite(rmse):
            raise ValueError("Regression failed to converge. Check feature scales and values.")
        return {
            "training_rows": training, "test_rows": total - training,
            "rmse": rmse, "r2": r2 if math.isfinite(r2) else None,
            "intercept": model.intercept,
            "coefficients": dict(zip(features, model.coefficients.toArray().tolist())),
        }
    finally:
        data.unpersist()


def kmeans_clustering(df, features, k):
    if type(k) is not int or k < 2:
        raise ValueError("K must be an integer of at least 2.")
    data = _vectors(df, features).select("features").cache()
    try:
        if data.distinct().limit(k).count() < k:
            raise ValueError("K cannot exceed the number of distinct complete feature rows.")
        model = KMeans(k=k, seed=42).fit(data)
        sizes = model.summary.clusterSizes
        return {
            "rows": sum(sizes), "training_cost": model.summary.trainingCost,
            "clusters": [
                {"cluster": i, "size": sizes[i], "center": dict(zip(features, center.tolist()))}
                for i, center in enumerate(model.clusterCenters())
            ],
        }
    finally:
        data.unpersist()


def correlation_analysis(df, column1, column2):
    data = _numeric_data(df, [column1, column2])
    stats = data.agg(
        F.count("*").alias("rows"),
        F.try_divide(
            F.covar_pop("x0", "x1"), F.stddev_pop("x0") * F.stddev_pop("x1")
        ).alias("correlation"),
    ).first()
    if stats.rows < 2 or stats.correlation is None or not math.isfinite(stats.correlation):
        raise ValueError("Pearson correlation needs two varying columns and at least two complete pairs.")
    return stats.asDict()


def aggregation_analysis(df, group_column, operation, value_column=None):
    if group_column not in df.columns:
        raise ValueError("Choose an existing grouping column.")
    if operation == "Count":
        metric = F.count("*")
    elif operation == "Average":
        if value_column not in numeric_columns(df):
            raise ValueError("Select a numeric column to average.")
        metric = F.avg(F.when(~missing(df.schema[value_column]), column(value_column).cast("double")))
    else:
        raise ValueError("Choose Count or Average.")
    name = operation if group_column.lower() != operation.lower() else f"{operation} (result)"
    return df.groupBy(column(group_column)).agg(metric.alias(name))


TASKS = {
    "Supervised Learning": supervised_learning,
    "Unsupervised Learning": kmeans_clustering,
    "Statistical Analysis": correlation_analysis,
    "Aggregation": aggregation_analysis,
}
