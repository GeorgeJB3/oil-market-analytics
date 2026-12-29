import pytest
import pandas as pd
import datetime
from unittest.mock import MagicMock

from src.transforms.bronze.bronze_macro import build_nomis_df, build_ons_df, build_fred_dfs, FRED_SERIES


def test_nomis_api_success():
    fake_df = pd.DataFrame({
        "date": ["Apr 2021-Jun 2021"],
        "Economic Activity": ["Total unemployed - aged 16 and over"],
        "Value Type": ["Level"],
        "value": [4.5]
    })
    fake_fetcher = MagicMock()
    fake_fetcher.fetch.return_value = fake_df
    fake_url = "fake.url"

    before = datetime.datetime.now()
    result = build_nomis_df("unemployment", fake_url, fetcher=fake_fetcher)
    after = datetime.datetime.now()

    assert "Economic_Activity" in result.columns
    assert "Value_Type" in result.columns
    assert all(" " not in c for c in result.columns)
    assert all(result["macro"] == "unemployment")
    assert result['source_system'].tolist() == ['nomis_api']
    assert all(result["ingestion_timestamp"] >= before)
    assert all(result["ingestion_timestamp"] <= after)
    fake_fetcher.fetch.assert_called_once_with()


def test_nomis_returns_none():
    fake_fetcher = MagicMock()
    fake_fetcher.fetch.return_value = None
    fake_url = "fake.url"

    result = build_nomis_df(name="unemployment", url=fake_url, fetcher=fake_fetcher)

    assert result is None
    assert fake_fetcher.fetch.call_count == 1
    fake_fetcher.fetch.assert_called_once_with()


def test_nomis_empty_df_returns_none():
    fake_df = pd.DataFrame()
    fake_fetcher = MagicMock()
    fake_fetcher.fetch.return_value = fake_df
    fake_url = "fake.url"

    result = build_nomis_df("unemployment", fake_url, fetcher=fake_fetcher)

    assert result is None
    fake_fetcher.fetch.assert_called_once_with()


def test_ons_api_success():
    fake_df = pd.DataFrame({
        "period": ["2021 JAN", "2021 FEB"],
        "rate": [0.7, 0.4],
    })
    fake_fetcher = MagicMock()
    fake_fetcher.fetch.return_value = fake_df
    fake_url = 'fake.url'

    before = datetime.datetime.now()
    result = build_ons_df(name="cpi", url=fake_url, fetcher=fake_fetcher)
    after = datetime.datetime.now()

    assert "macro" in result.columns
    assert "rate" in result.columns
    assert all(result["macro"] == "cpi")
    assert all(result["source_system"] == "ons_api")
    assert all(result["ingestion_timestamp"] >= before)
    assert all(result["ingestion_timestamp"] <= after)
    fake_fetcher.fetch.assert_called_once_with()


def test_ons_returns_none():
    fake_fetcher = MagicMock()
    fake_fetcher.fetch.return_value = None
    fake_url = "fake.url"

    result = build_ons_df(name="ons", url=fake_url, fetcher=fake_fetcher)

    assert result is None
    assert fake_fetcher.fetch.call_count == 1
    fake_fetcher.fetch.assert_called_once_with()


def test_ons_empty_df_returns_none():
    fake_df = pd.DataFrame()
    fake_fetcher = MagicMock()
    fake_fetcher.fetch.return_value = fake_df
    fake_url = "fake.url"

    result = build_ons_df(name="ons", url=fake_url, fetcher=fake_fetcher)

    assert result is None
    fake_fetcher.fetch.assert_called_once_with()

# Tests to write

# All use a MagicMock fetcher and a fake frame like pd.DataFrame({"date": [...], "value": [...]}).
def make_fake_fred(value):
    return pd.DataFrame({
        "date": ["2026-01-01", "2026-01-01"],
        "value": [value, value],
    })
# All succeed: use side_effect = [df1, df2, df3, df4] with a different frame for each, or return_value = fake_df. 
# Assert there are four keys, and that every frame has ingestion_timestamp and source_system. 
# With return_value, all four tables get the same frame object, so use side_effect if you want to check the right frame goes to the right table.
def test_fred_success():
    df1, df2, df3, df4 = (make_fake_fred(v) for v in [1.0, 2.0, 3.0, 4.0])
    fake_fetcher = MagicMock()
    fake_fetcher.fetch.side_effect = [df1, df2, df3, df4]

    result = build_fred_dfs(fetcher=fake_fetcher)
    tables = list(FRED_SERIES)

    assert len(result) == 4
    for df in result.values():
        assert "ingestion_timestamp" in df.columns
        assert "source_system" in df.columns
    assert result[tables[0]]['value'].iloc[0] == 1.0


# Some fail: fake_fetcher.fetch.side_effect = [df1, None, df3, df4]. 
# Assert the result has three keys and that the failed table's name isn't among them. 
# The order depends on the dict order, which is the order you defined, so the second table is the one that fails.

def test_fred_some_fail():
    df1, df3, df4 = (make_fake_fred(v) for v in [1.0, 3.0, 4.0])
    fake_fetcher = MagicMock()
    fake_fetcher.fetch.side_effect = [df1, None, df3, df4]

    result = build_fred_dfs(fetcher=fake_fetcher)
    tables = list(FRED_SERIES)

    assert len(result) == 3
    for df in result.values():
        assert "ingestion_timestamp" in df.columns
        assert "source_system" in df.columns
    assert result[tables[2]]['value'].iloc[0] == 3.0
    assert tables[1] not in result

# All fail: fetch.return_value = None. Assert result == {} and fake_fetcher.fetch.call_count == 4.

def test_fred_all_fail_returns_empty_dict():
    fake_fetcher = MagicMock()
    fake_fetcher.fetch.side_effect = [None, None, None, None]

    result = build_fred_dfs(fetcher=fake_fetcher)
    tables = list(FRED_SERIES)

    assert len(result) == 0
    assert type(result) == dict
    assert fake_fetcher.fetch.call_count == 4


def test_fred_empty_df_is_skipped():
    df1, df3, df4 = (make_fake_fred(v) for v in [1.0, 3.0, 4.0])
    fake_fetcher = MagicMock()
    empty_df = pd.DataFrame()
    fake_fetcher.fetch.side_effect = [df1, empty_df, df3, df4]

    result = build_fred_dfs(fetcher=fake_fetcher)
    tables = list(FRED_SERIES)

    assert len(result) == 3
    assert type(result) == dict
    assert fake_fetcher.fetch.call_count == 4
    assert result[tables[3]]['value'].iloc[0] == 4.0