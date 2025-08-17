from pyspark.sql import SparkSession
from pyspark.sql.functions import col, sum as spark_sum
from pyspark.sql.types import FloatType, IntegerType

spark = SparkSession.builder.appName("HW_03_Sandbox").getOrCreate()

# Task 1
products_df = spark.read.csv('./data/products.csv', header=True)
purchases_df = spark.read.csv('./data/purchases.csv', header=True)
users_df = spark.read.csv('./data/users.csv', header=True)

products_df.show()
purchases_df.show()
users_df.show()


# Task 2
products_df = products_df.dropna()
purchases_df = purchases_df.dropna()
users_df = users_df.dropna()


# Task 3
purch_prod_df = purchases_df.join(products_df, on='product_id', how='inner')
purch_prod_df \
    .select(
        'category',
        (col('quantity').cast(IntegerType()) * col('price').cast(FloatType())).alias('total_price')
    ) \
    .groupBy('category') \
    .agg({'total_price': 'sum'}) \
    .show()

# Task 4
all_data_df = users_df.join(purch_prod_df, on='user_id', how='inner')
all_data_df \
    .select(
        'category',
        'age',
        (col('quantity').cast(IntegerType()) * col('price').cast(FloatType())).alias('total_price')
    ) \
    .where((col('age') >= 18) & (col('age') <= 25)) \
    .groupBy('category') \
    .agg({'total_price': 'sum'}) \
    .show()

# Task 5
total_costs = all_data_df \
    .select(spark_sum((col('quantity').cast(IntegerType()) * col('price').cast(FloatType())))) \
    .collect()[0][0]
print(f'Total costs: {total_costs}')

all_data_df \
    .select(
        'category',
        (col('quantity').cast(IntegerType()) * col('price').cast(FloatType())).alias('total_price')
    ) \
    .where((col('age') >= 18) & (col('age') <= 25)) \
    .groupBy('category') \
    .agg(spark_sum('total_price').alias('total_cost')) \
    .select('category', (col('total_cost') / total_costs)) \
    .show()

# Task 6
all_data_df \
    .select(
        'category',
        (col('quantity').cast(IntegerType()) * col('price').cast(FloatType())).alias('total_price')
    ) \
    .where((col('age') >= 18) & (col('age') <= 25)) \
    .groupBy('category') \
    .agg(spark_sum('total_price').alias('total_cost')) \
    .select('category', (col('total_cost') / total_costs).alias("cost_perc")) \
    .sort(col('cost_perc').desc()) \
    .limit(3) \
    .show()