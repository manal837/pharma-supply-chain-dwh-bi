"""Unit tests: every reject rule must actually fire on a deliberately corrupted record (no database needed)."""
import numpy as np
import pandas as pd
import pytest
from config.data_dictionary import raw_columns
from ingestion import dq


def frame(raw_dir, name, n=40):
    return pd.read_csv(raw_dir / name, dtype=str, keep_default_na=False, nrows=n)


def run(df, domain, **ctx):
    typed, reject, reasons, stats, nulls, key = dq.validate(df, domain, ctx)
    return reject, reasons, {s[0]: s[3] for s in stats}


def ctx_for(raw_dir):
    m = pd.read_csv(raw_dir / "01_master_data.csv", dtype=str)
    return dict(medicines=set(m.MedicineID))


def test_clean_source_rows_pass(raw_dir):
    reject, _, _ = run(frame(raw_dir, "01_master_data.csv"), "master")
    assert not reject.any()


def test_master_bad_price_and_flag(raw_dir):
    df = frame(raw_dir, "01_master_data.csv", 5)
    df.loc[0, "WholesalePriceUSD"] = "-1"; df.loc[1, "ColdChainFlag"] = "X"
    _, reasons, st = run(df, "master")
    assert st["PRICE_NOT_POSITIVE"] >= 1 and st["INVALID_COLDCHAIN_FLAG"] == 1


def test_missing_key_and_duplicate_key(raw_dir):
    df = frame(raw_dir, "01_master_data.csv", 5)
    df.loc[2, "MedicineID"] = ""
    df = pd.concat([df, df.iloc[[0]]], ignore_index=True)
    _, reasons, st = run(df, "master")
    assert st["MISSING:MedicineID"] == 1 and st["DUPLICATE_BUSINESS_KEY"] == 1


def test_warehouse_rules(raw_dir):
    ctx = ctx_for(raw_dir)
    df = frame(raw_dir, "04_warehouse_data.csv", 20)
    ctx.update(delivery_lines=set(df.InboundShipmentID + "|" + df.InboundShipmentLineNumber), batches=set(df.ProductionBatchID))
    df.loc[0, "ClosingQuantityPacks"] = str(int(df.loc[0, "ClosingQuantityPacks"]) + 7)       # identity broken
    df.loc[1, "ShippedQuantityPacks"] = "-5"                                                   # negative quantity
    df.loc[2, "MedicineID"] = "MED999"                                                         # unknown medicine
    df.loc[3, "SnapshotDate"] = "2024-13-45"                                                   # invalid date
    df.loc[4, "ProductionBatchID"] = "B00-XXX-000000"                                          # unknown batch
    df.loc[5, "InboundShipmentID"] = "NOPE"                                                    # broken lineage
    _, reasons, st = run(df, "warehouse", **ctx)
    for rule in ("CLOSING_IDENTITY_BROKEN", "NEGATIVE_QUANTITY", "UNKNOWN_MEDICINE", "INVALID_TYPE:SnapshotDate", "UNKNOWN_BATCH", "UNKNOWN_INBOUND_SHIPMENT_LINE"):
        assert st[rule] >= 1, rule


def test_sales_rules(raw_dir):
    ctx = ctx_for(raw_dir)
    df = frame(raw_dir, "05_pharmacy_sales_data.csv", 20)
    ctx.update(lots=set(df.WarehouseLotID), batches=set(df.ProductionBatchID))
    df.loc[0, "QuantitySoldPacks"] = "0"; df.loc[1, "UnitRetailPriceUSD"] = "-3"; df.loc[2, "WarehouseLotID"] = "WHLOT-9999999"
    df.loc[3, "ReturnFlag"] = "maybe"; df.loc[4, "SalesDate"] = "31/12/2025"; df.loc[5, "GrossSalesAmountUSD"] = "999"
    _, reasons, st = run(df, "sales", **ctx)
    for rule in ("NON_POSITIVE_QUANTITY", "NON_POSITIVE_PRICE", "UNKNOWN_LOT", "INVALID_FLAG_VALUE", "INVALID_TYPE:SalesDate"):
        assert st[rule] >= 1, rule
    assert st["WARN_GROSS_IDENTITY"] >= 1                          # warning rules are logged ...
    assert not reasons[5]                                           # ... but do NOT reject the record


def test_iot_impossible_values(raw_dir):
    df = frame(raw_dir, "07_iot_streaming_data.csv", 30)
    ctx = dict(shipments=set(df.ShipmentID[df.ShipmentID != ""]))
    df.loc[0, "TemperatureC"] = "212"; df.loc[1, "RelativeHumidityPct"] = "140"; df.loc[2, "EventTimestampUTC"] = ""
    df.loc[3, "ShipmentID"] = ""; df.loc[3, "StorageZoneID"] = ""; df.loc[4, "ShockG"] = "-1"
    _, reasons, st = run(df, "iot", **ctx)
    for rule in ("TEMPERATURE_IMPOSSIBLE", "HUMIDITY_OUT_OF_RANGE", "MISSING:EventTimestampUTC", "NO_ASSET_LINK", "NEGATIVE_SHOCK"):
        assert st[rule] >= 1, rule


def test_hospital_and_manufacturing_rules(raw_dir):
    ctx = ctx_for(raw_dir)
    h = frame(raw_dir, "06_hospital_demand_data.csv", 10)
    h.loc[0, "DemandMonth"] = "2024-03-15"; h.loc[1, "ConsumedQuantityPacks"] = "-4"
    _, _, st = run(h, "hospital", **ctx)
    assert st["MONTH_NOT_FIRST_DAY"] == 1 and st["NEGATIVE_QUANTITY"] >= 1
    m = frame(raw_dir, "02_manufacturing_data.csv", 10)
    m.loc[0, "ExpiryDate"] = "2000-01-01"; m.loc[1, "ReleasedQuantityPacks"] = "99999999"; m.loc[2, "BatchStatus"] = "Weird"
    _, _, st = run(m, "manufacturing", **ctx)
    assert st["DATE_SEQUENCE_INVALID"] >= 1 and st["RELEASED_GT_ACTUAL"] >= 1 and st["INVALID_BATCH_STATUS"] == 1


def test_none_text_is_not_missing(raw_dir):
    df = frame(raw_dir, "05_pharmacy_sales_data.csv", 200)
    typed, *_ = dq.cast_frame(df, "sales")
    assert (typed.PromotionCode == "None").any() and not typed.PromotionCode.isna().any()


def test_leading_zero_identifiers_preserved(raw_dir):
    df = frame(raw_dir, "01_master_data.csv", 3)
    typed, *_ = dq.cast_frame(df, "master")
    assert typed.GTIN14.str.len().eq(14).all() and typed.GTIN14.str.startswith("0").all()
