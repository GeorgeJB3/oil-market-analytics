import logging
import pandas as pd
import datetime
import yfinance as yf
# from pyspark.sql.functions import lit, current_timestamp
# from pyspark.sql.utils import AnalysisException
# from src.ingestion.index_ingest import fetch_SP500_data, fetch_ftse100_data, fetch_dollar_index_data
# from src.ingestion.index import IndexSeries, YfinanceFetcher
# from ingestion.old_index_ingest import fetch_SP500_data, fetch_ftse100_data, fetch_dollar_index_data
from src.ingestion.index import IndexSeries, YfinanceFetcher

SCHEMA_NAME = "oil_analytics"
SP_TABLE_NAME = "raw_spy"
FTSE_TABLE_NAME = "raw_ftse100"
DXY_TABLE_NAME = "raw_dxy"
TABLE_NAME = "bronze_index_prices"

logger = logging.getLogger(__name__)

index_to_fetch = {"SPY": "SP_500",
         "^FTSE": "FTSE_100",
         "dx-y.nyb": "DXY"}


def create_bronze_index_df(index_to_fetch, fetcher= None) -> pd.DataFrame:
    """
    Fetch daily prices for each ticker and return them as one pandas DataFrame.

    Standardises column names and dates, drops today's partial row, and adds
    `ticker`, `ingestion_timestamp` and `source_system` columns. Tickers that
    return no data are logged and skipped.

    Args:
        index_to_fetch (dict): Mapping of yfinance ticker to a label,
            e.g. {"SPY": "S&P_500"}.
        fetcher (YfinanceFetcher, optional): Defaults to a real
            `YfinanceFetcher`. Injected in tests.

    Returns:
        pandas.DataFrame or None: Combined prices, or None if no ticker
        returned data.
    """
    run_ts = datetime.datetime.now()
    today = pd.Timestamp(run_ts.date())
    
    fetcher = fetcher or YfinanceFetcher(yf)
    df_list = []

    for ticker, name in index_to_fetch.items():
        df = fetcher.fetch(IndexSeries(ticker=ticker, name=name))
        if df is None:
            logger.error(f"No data loaded for ticker: {ticker}, name: {name}")
            continue

        df.columns = [c.replace(" ", "_") for c in df.columns]
        df["ticker"] = ticker
        df["ingestion_timestamp"] = run_ts
        df["source_system"] = "yfinance"
        df["Date"] = df["Date"].dt.tz_localize(None).astype("datetime64[ns]")
        df = df[df["Date"].dt.normalize() < today].copy()
        df_list.append(df)

    if not df_list:
        logger.error("No index data fetched for any ticker")
        return None
    
    return pd.concat(df_list, ignore_index=True)


def load_bronze_index_prices(spark, pdf, table=TABLE_NAME) -> None:
    """
    Write bronze index prices to a Delta table, inserting only new rows.

    Creates the table on the first run. On later runs, merges on (Date, ticker)
    and inserts rows that don't already exist; existing rows are never updated.

    Args:
        spark (SparkSession): Active Spark session.
        pdf (pandas.DataFrame): Output of `create_bronze_index_df`.
        table (str): Target table. Defaults to TABLE_NAME.
    """
    temp_view = "incoming_index"

    if pdf is None or pdf.empty:
        logger.error("No index data to load; skipping write")
        return
    df = spark.createDataFrame(pdf)

    if not spark.catalog.tableExists(table):
        df.write.saveAsTable(table)
        return

    df.createOrReplaceTempView(temp_view)
    query = f"""
        MERGE INTO {table} t
        USING {temp_view} s
        ON t.Date = s.Date AND t.ticker = s.ticker
        WHEN NOT MATCHED THEN INSERT *
        """
    spark.sql(query)





# def create_bronze_sp500(spark): 
#     """  
#     Create the bronze table for S&P 500 index data.

#     Fetches raw S&P 500 data via the ingestion function, converts it
#     into a Spark DataFrame, standardises column names, and adds
#     ingestion metadata. The processed dataset is stored in
#     `oil_analytics.bronze_sp500`.

#     Args:
#         spark (SparkSession): Active Spark session used to transform
#             and persist the dataset.
#     """
    
#     spy_df = fetch_SP500_data(spark)
#     spark_spy_df = spark.createDataFrame(spy_df)

#     bronze_spy_df = spark_spy_df.toDF(*[c.replace(" ", "_") for c in spark_spy_df.columns])
#     bronze_spy_df = bronze_spy_df \
#         .withColumn("ingestion_timestamp", current_timestamp()) \
#         .withColumn("source_system", lit("yfinance"))

#     try: 
#         bronze_spy_df.write.mode("append").saveAsTable(f"{SCHEMA_NAME}.{SP_TABLE_NAME}")
#         print(f"Created bronze table {SCHEMA_NAME}.{SP_TABLE_NAME}")
#     except AnalysisException as ae:
#         print(f"Analysis error when saving bronze table: {ae}")
#     except Exception as e:
#         print(f"Unexpected error saving bronze table {SCHEMA_NAME}.{SP_TABLE_NAME}: {e}")


# def create_bronze_ftse100(spark):
#     """   
#     Create the bronze table for FTSE 100 index data.

#     Retrieves FTSE 100 data, converts it into a Spark DataFrame,
#     normalises column names, and appends ingestion metadata. The
#     resulting dataset is saved to `oil_analytics.bronze_ftse100`.

#     Args:
#         spark (SparkSession): Active Spark session used to transform
#             and persist the dataset.    
#     """
#     ftse_df = fetch_ftse100_data(spark)

#     spark_ftse_df = spark.createDataFrame(ftse_df)
#     bronze_ftse_df = spark_ftse_df.toDF(*[c.replace(" ", "_") for c in spark_ftse_df.columns])
#     bronze_ftse_df = bronze_ftse_df \
#         .withColumn("ingestion_timestamp", current_timestamp()) \
#         .withColumn("source_system", lit("yfinance"))

#     try:
#         bronze_ftse_df.write.mode("append").saveAsTable(f"{SCHEMA_NAME}.{FTSE_TABLE_NAME}")
#         print(f"Created bronze table {SCHEMA_NAME}.{FTSE_TABLE_NAME}")
#     except AnalysisException as ae:
#         print(f"Analysis error when saving bronze table: {ae}")
#     except Exception as e:
#         print(f"Unexpected error saving bronze table {SCHEMA_NAME}.{FTSE_TABLE_NAME}: {e}")


# def create_bronze_dxy(spark):
#     """  
#     Create the bronze table for Dollar Index (DXY) data.

#     Pulls Dollar Index data, converts it into a Spark DataFrame,
#     standardises column names, and adds ingestion metadata. The
#     curated dataset is written to `oil_analytics.bronze_dollar_index`.

#     Args:
#         spark (SparkSession): Active Spark session used to transform
#             and persist the dataset.
#     """
#     dxy_df = fetch_dollar_index_data(spark)
#     spark_dxy_df = spark.createDataFrame(dxy_df)
#     bronze_dxy_df = spark_dxy_df.toDF(*[c.replace(" ", "_") for c in spark_dxy_df.columns])
#     bronze_dxy_df = bronze_dxy_df \
#         .withColumn("ingestion_timestamp", current_timestamp()) \
#         .withColumn("source_system", lit("yfinance"))

#     try: 
#         bronze_dxy_df.write.mode("append").saveAsTable(f"{SCHEMA_NAME}.{DXY_TABLE_NAME}")
#         print(f"Created bronze table {SCHEMA_NAME}.{DXY_TABLE_NAME}")
#     except AnalysisException as ae:
#         print(f"Analysis error when saving bronze table: {ae}")
#     except Exception as e:
#         print(f"Unexpected error saving bronze table {SCHEMA_NAME}.{DXY_TABLE_NAME}: {e}")


# def generate_bronze_index_tables(spark):
#     """
#     Build all bronze index tables in one step.

#     Runs the individual functions for S&P 500, FTSE 100, and Dollar
#     Index so each dataset is ingested, cleaned, and saved into its
#     bronze-level table.

#     Args:
#         spark (SparkSession): Active Spark session used to execute
#             the ingestion and persistence steps.
#     """
#     create_bronze_sp500(spark)
#     create_bronze_ftse100(spark)
#     create_bronze_dxy(spark)
    