from pyspark.sql.functions import col , lit , current_timestamp , sum as _sum  , date_sub
from delta.tables import DeltaTable
from pydeequ import Check , CheckLevel
from pydeequ.verification import VerificationSuite , VerificationResult
from pyspark.sql.functions import to_date
import os
from pyspark.sql.functions import  current_date
# date_str = dbutils.widgets.get('current_date')

date_str = "2024-07-26"

bookings_data = f"gs://databricks-8259555642543459-unitycatalog/bookings/bookings_{date_str}.csv"
customers_data = f"gs://databricks-8259555642543459-unitycatalog/customers/customers_{date_str}.csv"
print(bookings_data)
print(customers_data)


bookings_df = spark.read.format('csv').option('header' , 'true').option('inferSchema' , 'true').option('quote' , '"').option('multiline' , 'true').load(bookings_data)


customers_df = spark.read.format('csv').option('header', 'true').option('inferSchema' , 'true').option('quote', '"').option('multiline' ,'true').load(customers_data)

# data qialotu checks on bookings_df

check_incremental = Check(spark , CheckLevel.Error ,'bookings date check' ) \
    .hasSize(lambda x : x > 0)\
    .isUnique('booking_id')\
    .isComplete('customer_id')\
    .isComplete('amount')\
    .isNonNegative('amount')\
    .isNonNegative('quantity')\
    .isNonNegative('discount')
# data quality check on customers_df
check_scd = Check(spark , CheckLevel.Error , 'customer data check')\
    .hasSize(lambda x: x >0)\
    .isUnique('customer_id')\
    .isComplete('customer_name')\
    .isComplete('customer_address')

booking_dq_check = VerificationSuite(spark)\
    .onData(bookings_df)\
    .addCheck(check_incremental)\
    .run()


customer_dq_check = VerificationSuite(spark)\
    .onData(customers_df)\
    .addCheck(check_scd)\
    .run()

bookings_data_check_df = VerificationResult.checkResultsAsDataFrame(spark , booking_dq_check)
# display(bookings_data_check_df)

customers_data_check_df = VerificationResult.checkResultsAsDataFrame(spark , customer_dq_check)
# display(customers_data_check_df)




# if booking_dq_check.status != 'Success':
#     raise ValueError('Bookings data quality failed')

# if customer_dq_check.status != 'Success':
#     raise ValueError('Customers data quality failed')

# adding injestion time
bookings_df_incremental = bookings_df.withColumn('ingestion_time' , current_timestamp())
  
#joining bookings_data with customer_data
df_joined = bookings_df_incremental.join(customers_df , on='customer_id' )
# calculations
df_transformed = df_joined.withColumn('total_cost' , col('amount') - col('discount')).filter(col('quantity')> 0)
# group by aggrate of df_transformed

df_transformed_agg = df_transformed.groupBy('booking_type' , 'customer_id').agg(
    _sum('total_cost').alias('total_amount_sum'),
    _sum('quantity').alias('total_quantity_sum')
)
fact_table_path = 'temp.default.booking_fact'
fact_table_exists = spark.catalog.tableExists(fact_table_path)

if fact_table_exists :
    df_existing_fact = spark.read.format('delta').table(fact_table_path)

    df_combined = df_existing_fact.unionByName(df_transformed_agg, allowMissingColumns=True)
    # group by on total dataset
    df_final_agg = df_combined.groupBy('booking_type' , 'customer_id').agg(
        _sum('total_amount_sum').alias('total_amount_sum'),
        _sum('total_quantity_sum').alias('total_quantity_sum')
        )
else:
    df_final_agg = df_transformed_agg
df_final_agg.write.format('delta').mode('overwrite').option('overwriteSchema' , 'true').saveAsTable(fact_table_path)

# scd2 merge

scd_table_path = 'temp.default.customer_scd'
scd_table_exists = spark.catalog.tableExists(scd_table_path)

if scd_table_exists:
    # Load the existing Delta table
    scd_table = DeltaTable.forName(spark, scd_table_path)
    
 
    scd_table.alias('scd')\
        .merge(
            source = customers_df.alias('updates'),
            condition = "scd.customer_id = updates.customer_id AND scd.valid_to = '9999-12-31'"
        )\
        .whenMatchedUpdate(
            condition = """
                scd.customer_name != updates.customer_name OR 
                scd.customer_address != updates.customer_address OR 
                scd.phone_number != updates.phone_number OR 
                scd.email != updates.email
            """,
            set = {
                "valid_to": "updates.valid_from"
            }
        )\
        .execute()
    
 
    customers_df.write.format('delta').mode('append').saveAsTable(scd_table_path)
else:
   
    customers_df.write.format('delta').mode('overwrite').saveAsTable(scd_table_path)

# Display the final result
display(spark.table(scd_table_path))



