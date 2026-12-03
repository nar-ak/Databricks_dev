from pyspark import pipelines as dp
from pyspark.sql.functions import *

@dp.temporary_view()                                                    #This will creaate a new view which will act as source
def cdctable2():                                                          
    return spark.readStream.format("delta").table("learning.source.cdctable2")
                                                  
dp.create_streaming_table(                                           
    name="learning.target.target_scd2",                                  #This will create a target table
    comment="This is a table created from a CDC table",
    table_properties={"pipelines.autoOptimize.managed": "true"})

dp.create_auto_cdc_flow(
    target="learning.target.target_scd2",
    source="cdctable2",
    keys=["userid"],                                                     #This will be the key column
    sequence_by=col("sequence"),                                         #This will be the sequence column - audit kind of column --it will act as start date 
    apply_as_deletes = expr("sequence IS NULL"),                         
    except_column_list = ['sequence'],
    stored_as_scd_type = 2
)
                                                  