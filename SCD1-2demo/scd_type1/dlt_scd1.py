from pyspark import pipelines as dp
from pyspark.sql.functions import *

@dp.temporary_view()                                                    #This will creaate a new view which will act as source
def cdctable():                                                          
    return spark.readStream.format("delta").table("learning.source.cdctable")
                                                  
dp.create_streaming_table(                                           
    name="learning.target.target_scd1",                                  #This will create a target table
    comment="This is a table created from a CDC table",
    table_properties={"pipelines.autoOptimize.managed": "true"})

dp.create_auto_cdc_flow(
    target="learning.target.target_scd1",
    source="cdctable",
    keys=["userid"],                                                     #This will be the key column
    sequence_by=col("date_col"),                                         #This will be the sequence column -  audit kind of column
    apply_as_deletes = expr("date_col IS NULL"),                         #If record value is null , it will be considered as a delete, means row is deleted
    except_column_list = ['date_col'],
    stored_as_scd_type = 1
)
                                                  