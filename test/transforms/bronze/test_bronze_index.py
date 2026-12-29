import pytest
import pandas as pd
import datetime
from pandas.api.types import is_datetime64_any_dtype
from unittest.mock import MagicMock
from src.transforms.bronze.bronze_index import create_bronze_index_df, load_bronze_index_prices


def make_fake_prices(dates):
    """Build a dataframe to mock YfinanceFetcher.fetch return value"""
    return pd.DataFrame({
        "Date": pd.to_datetime(dates).tz_localize("America/New_York"),
        "Open": [1.0] * len(dates),
        "High": [1.0] * len(dates),
        "Low": [1.0] * len(dates),
        "Close": [1.0] * len(dates),
        "Volume": [100] * len(dates),
        "Dividends": [0.0] * len(dates),
        "Stock Splits": [0.0] * len(dates),
    })


def test_todays_row_is_dropped():
    today = pd.Timestamp.now().normalize()
    yesterday = today - pd.Timedelta(days=1)

    fake_fetcher = MagicMock()
    fake_fetcher.fetch.return_value = make_fake_prices([yesterday, today])

    result = create_bronze_index_df({"SPY": "S&P_500"}, fetcher=fake_fetcher)

    assert len(result) == 1
    assert result['Date'].iloc[0] == yesterday


def test_one_ticker_returns_none():
    today = pd.Timestamp.now().normalize()
    yesterday = today - pd.Timedelta(days=1)

    df = make_fake_prices([yesterday])

    fake_fetcher = MagicMock()
    fake_fetcher.fetch.side_effect = [df, None]

    result = create_bronze_index_df({"SPY": "S&P_500", "^FTSE": "FTSE_100"}, fetcher=fake_fetcher)

    assert len(result) == 1
    assert result['ticker'].unique() == ["SPY"]


def test_returns_none_when_all_tickers_fail():
    fake_fetcher = MagicMock()
    fake_fetcher.fetch.return_value = None

    result = create_bronze_index_df({"SPY": "S&P_500", "^FTSE": "FTSE_100"}, fetcher=fake_fetcher)

    assert result is None
    assert fake_fetcher.fetch.call_count == 2


def test_output_has_added_cols():
    today = pd.Timestamp.now().normalize()
    yesterday = today - pd.Timedelta(days=1)

    fake_fetcher = MagicMock()
    fake_fetcher.fetch.return_value = make_fake_prices([yesterday, today])

    before = datetime.datetime.now()
    result = create_bronze_index_df({"SPY": "S&P_500"}, fetcher=fake_fetcher)
    after = datetime.datetime.now()

    assert (result["ingestion_timestamp"] >= before).all()
    assert (result["ingestion_timestamp"] <= after).all()
    assert result['source_system'].tolist() == ['yfinance']
    assert result['ticker'].tolist() == ['SPY']
    assert is_datetime64_any_dtype(result['Date'])
    assert "Stock_Splits" in result.columns


def test_first_run_creates_table_without_merge():
    fake_spark = MagicMock()
    fake_spark.catalog.tableExists.return_value = False

    pdf = pd.DataFrame({"ticker": ["SPY"], "Date": [pd.Timestamp("2026-06-05")]})

    load_bronze_index_prices(fake_spark, pdf, table="test.bronze_index_prices")

    fake_spark.createDataFrame.return_value.write.saveAsTable.assert_called_once_with(
        "test.bronze_index_prices"
    )
    fake_spark.sql.assert_not_called()


@pytest.mark.parametrize("pdf", [None, pd.DataFrame()], ids=["none", "empty"])
def test_nothing_to_load_does_nothing(pdf):
    fake_spark = MagicMock()

    load_bronze_index_prices(fake_spark, pdf, table="test.bronze_index_prices")

    fake_spark.createDataFrame.assert_not_called()
    fake_spark.sql.assert_not_called()

    
def test_subsequent_runs_merge_dataframes():
    fake_spark = MagicMock()
    fake_spark.catalog.tableExists.return_value = True
    pdf = pd.DataFrame({"ticker": ["SPY"], "Date": [pd.Timestamp("2026-06-05")]})

    load_bronze_index_prices(fake_spark, pdf, table="test.bronze_index_prices")

    query = fake_spark.sql.call_args[0][0]

    fake_spark.createDataFrame.return_value.write.saveAsTable.assert_not_called()
    
    assert "MERGE INTO test.bronze_index_prices" in query
    assert "WHEN NOT MATCHED THEN INSERT" in query
    assert "UPDATE" not in query