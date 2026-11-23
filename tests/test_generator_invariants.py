"""Generated data must keep every business relationship (skipped if no generated cycle exists)."""
from pathlib import Path
import numpy as np
import pandas as pd
import pytest
from config import settings

CYC = sorted(Path(settings.GENERATED_DIR).glob("cycle_*/manifest.json"))
pytestmark = pytest.mark.skipif(not CYC, reason="no generated cycles")


def load(domain_stem):
    parts = [pd.read_csv(p.parent / f"{domain_stem}_{p.parent.name.replace('_', '')}.csv", dtype=str, keep_default_na=False) for p in CYC
             if (p.parent / f"{domain_stem}_{p.parent.name.replace('_', '')}.csv").exists()]
    return pd.concat(parts, ignore_index=True)


def test_shipped_equals_released_per_batch():
    m, d = load("02_manufacturing_data"), load("03_manufacturer_delivery_data")
    rel = m[m.BatchStatus == "Released"].set_index("ProductionBatchID").ReleasedQuantityPacks.astype(int)
    shp = d.groupby("ProductionBatchID").ShippedQuantityPacks.apply(lambda s: s.astype(int).sum())
    assert (shp.reindex(rel.index) == rel).all()
    assert not set(m[m.BatchStatus == "Rejected"].ProductionBatchID) & set(d.ProductionBatchID)


def test_delivery_identities():
    d = load("03_manufacturer_delivery_data")
    for c in ["ShippedQuantityPacks", "ReceivedQuantityPacks", "DamagedQuantityPacks", "ShortQuantityPacks"]:
        d[c] = d[c].astype(int)
    assert (d.ShippedQuantityPacks - d.DamagedQuantityPacks - d.ShortQuantityPacks == d.ReceivedQuantityPacks).all()
    on_time = pd.to_datetime(d.ActualDeliveryDate) <= pd.to_datetime(d.PromisedDeliveryDate)
    assert ((on_time) == (d.OnTimeDeliveryFlag == "Y")).all()
    assert (((d.ReceivedQuantityPacks == d.ShippedQuantityPacks) & on_time) == (d.OTIFFlag == "Y")).all()
    assert (d.SSCC18.str.len() == 18).all()


def test_sscc_check_digits_valid():
    from data_generation.generator import gs1_check
    d = load("03_manufacturer_delivery_data")
    assert all(gs1_check(s[:17]) == int(s[17]) for s in d.SSCC18)


def test_cold_chain_batches_routed_to_cold_hub():
    d = load("03_manufacturer_delivery_data")
    assert (d[d.ColdChainRequiredFlag == "Y"].DestinationWarehouseID == "WH006").all()


def test_warehouse_identities_and_unique_ids():
    w = load("04_warehouse_data")
    for c in w.columns:
        if c.endswith("Packs"):
            w[c] = w[c].astype(int)
    calc = w.OpeningQuantityPacks + w.ReceivedQuantityPacks - w.ShippedQuantityPacks + w.TransferInQuantityPacks - w.TransferOutQuantityPacks - w.DamagedQuantityPacks - w.ExpiredQuantityPacks + w.AdjustmentQuantityPacks
    assert (calc == w.ClosingQuantityPacks).all()
    assert (w.ClosingQuantityPacks == w.AvailableQuantityPacks + w.ReservedQuantityPacks + w.QuarantineQuantityPacks).all()
    assert (w[["ClosingQuantityPacks", "OpeningQuantityPacks"]] >= 0).all().all()
    assert w.InventorySnapshotID.is_unique and not w.duplicated(["WarehouseLotID", "SnapshotDate"]).any()


def test_sales_price_and_amount_identities():
    s = load("05_pharmacy_sales_data")
    m = pd.read_csv(settings.RAW_DIR / "01_master_data.csv")
    s["q"] = s.QuantitySoldPacks.astype(int)
    gross, disc, net = (s[c].astype(float) for c in ["GrossSalesAmountUSD", "DiscountAmountUSD", "NetSalesAmountUSD"])
    assert ((gross - disc - net).abs() < 0.011).all()
    assert (s.SalesTransactionID.is_unique)
    sd = pd.to_datetime(s.SalesDate, format="%m/%d/%Y"); dd = pd.to_datetime(s.PharmacyDeliveryDate, format="%m/%d/%Y"); ex = pd.to_datetime(s.BatchExpiryDate, format="%m/%d/%Y")
    assert (sd >= dd).all() and ((ex - sd).dt.days >= 9).all()


def test_iot_flags_consistent_with_thresholds():
    i = load("07_iot_streaming_data")
    t = i.TemperatureC.astype(float)
    brk = (t < i.StorageMinTempC.astype(float)) | (t > i.StorageMaxTempC.astype(float))
    assert (brk == (i.TemperatureBreachFlag == "Y")).all()
    assert i.SensorReadingID.is_unique and not i.duplicated(["DeviceID", "EventTimestampUTC"]).any()
    ing = pd.to_datetime(i.IngestionTimestampUTC.str.replace("Z", "")); ev = pd.to_datetime(i.EventTimestampUTC.str.replace("Z", ""))
    assert (ing >= ev).all()


def test_generator_is_deterministic(tmp_path):
    from data_generation.generator import Gen
    a = Gen(1, seed=7); a.gen_manufacturing(); b = Gen(1, seed=7); b.gen_manufacturing()
    pd.testing.assert_frame_equal(a.new_mfg, b.new_mfg)
