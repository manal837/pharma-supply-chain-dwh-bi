"""Vectorised data-quality engine: type casting, required fields and business rules.

Reject rules quarantine the record; rules whose name starts with WARN_ are logged but the record is kept.
"""
import numpy as np
import pandas as pd
from config.data_dictionary import columns, DICT

YN = {"Y", "N"}
REQUIRED = {
    "master": ["MedicineID", "GenericName", "ColdChainFlag", "UnitManufacturingCostUSD", "WholesalePriceUSD",
               "RecommendedRetailPriceUSD", "StorageMinTempC", "StorageMaxTempC"],
    "manufacturing": ["ManufacturingOrderID", "ProductionBatchID", "MedicineID", "PlantID", "OrderDate", "ActualCompletionDate",
                      "BatchReleaseDate", "ExpiryDate", "ActualQuantityPacks", "ReleasedQuantityPacks"],
    "delivery": ["ShipmentID", "ShipmentLineNumber", "ProductionBatchID", "MedicineID", "DestinationWarehouseID", "CarrierID",
                 "DispatchDate", "ActualDeliveryDate", "ShippedQuantityPacks", "ReceivedQuantityPacks", "SSCC18"],
    "warehouse": ["InventorySnapshotID", "SnapshotDate", "WarehouseLotID", "MedicineID", "WarehouseID", "StorageZoneID",
                  "ClosingQuantityPacks", "BatchExpiryDate"],
    "sales": ["SalesTransactionID", "SalesDate", "SalesTimestampUTC", "PharmacyID", "MedicineID", "WarehouseLotID",
              "QuantitySoldPacks", "UnitRetailPriceUSD", "NetSalesAmountUSD"],
    "hospital": ["HospitalDemandRecordID", "DemandMonth", "HospitalID", "MedicineID", "ForecastDemandPacks", "ConsumedQuantityPacks"],
    "iot": ["SensorReadingID", "DeviceID", "EventTimestampUTC", "TemperatureC", "RelativeHumidityPct"],
}


def cast_frame(df, domain):
    """Return (typed_df, {column: bool Series of cast failures}). Empty string = NULL (not a failure)."""
    typed = df.copy()
    fails = {}
    for c in columns(domain):
        col, t = c["column"], c["type"]
        s = df[col]
        empty = s.eq("") | s.isna()
        if t == "T":
            typed[col] = s.where(~empty, None)
            continue
        if t in ("I", "F"):
            v = pd.to_numeric(s.where(~empty), errors="coerce")
            bad = (~empty) & v.isna()
            if t == "I":
                bad |= (~empty) & v.notna() & (v != v.round())
                v = v.round().astype("Int64")
            typed[col] = v
        elif t in ("D", "DM"):
            v = pd.to_datetime(s.where(~empty), format="%Y-%m-%d" if t == "D" else "%m/%d/%Y", errors="coerce")
            bad = (~empty) & v.isna()
            typed[col] = v
        else:  # TS
            v = pd.to_datetime(s.where(~empty).str.replace("Z", "", regex=False), format="ISO8601", errors="coerce")
            bad = (~empty) & v.isna()
            typed[col] = v
        fails[col] = bad
    return typed, fails


def _neg(df, cols):
    m = pd.Series(False, index=df.index)
    for c in cols:
        m |= df[c].fillna(0) < 0
    return m


def _qty_cols(domain, df, exclude=()):
    return [c["column"] for c in columns(domain) if c["column"].endswith(("Packs",)) and c["column"] not in exclude and c["column"] in df]


def build_rules(domain, ctx):
    """Return list of (rule_name, fn(df)->bool mask of violations)."""
    R = []
    med = ctx.get("medicines", set())
    if domain == "master":
        R += [("PRICE_NOT_POSITIVE", lambda d: (d.WholesalePriceUSD <= 0) | (d.RecommendedRetailPriceUSD <= 0) | (d.UnitManufacturingCostUSD <= 0)),
              ("TEMP_RANGE_INVERTED", lambda d: d.StorageMinTempC >= d.StorageMaxTempC),
              ("INVALID_COLDCHAIN_FLAG", lambda d: ~d.ColdChainFlag.isin(YN)),
              ("WARN_PRICE_ORDER", lambda d: (d.RecommendedRetailPriceUSD < d.WholesalePriceUSD) | (d.WholesalePriceUSD < d.UnitManufacturingCostUSD))]
    elif domain == "manufacturing":
        R += [("UNKNOWN_MEDICINE", lambda d: ~d.MedicineID.isin(med)),
              ("DATE_SEQUENCE_INVALID", lambda d: (d.OrderDate > d.ActualStartDate) | (d.ActualStartDate > d.ActualCompletionDate) |
               (d.ActualCompletionDate > d.QualitySampleDate) | (d.QualitySampleDate > d.BatchReleaseDate) | (d.BatchReleaseDate >= d.ExpiryDate)),
              ("NEGATIVE_QUANTITY", lambda d: _neg(d, _qty_cols("manufacturing", d))),
              ("RELEASED_GT_ACTUAL", lambda d: d.ReleasedQuantityPacks > d.ActualQuantityPacks),
              ("YIELD_OUT_OF_RANGE", lambda d: (d.YieldPct < 0) | (d.YieldPct > 100)),
              ("INVALID_BATCH_STATUS", lambda d: ~d.BatchStatus.isin({"Released", "Rejected"}))]
    elif domain == "delivery":
        R += [("UNKNOWN_MEDICINE", lambda d: ~d.MedicineID.isin(med)),
              ("UNKNOWN_BATCH", lambda d: ~d.ProductionBatchID.isin(ctx.get("batches", set()))),
              ("DISPATCH_AFTER_DELIVERY", lambda d: d.DispatchDate > d.ActualDeliveryDate),
              ("NEGATIVE_QUANTITY", lambda d: _neg(d, _qty_cols("delivery", d))),
              ("RECEIVED_GT_SHIPPED", lambda d: d.ReceivedQuantityPacks > d.ShippedQuantityPacks),
              ("INVALID_FLAG_VALUE", lambda d: ~d.OTIFFlag.isin(YN) | ~d.OnTimeDeliveryFlag.isin(YN) | ~d.InFullDeliveryFlag.isin(YN)),
              ("INVALID_SSCC18", lambda d: d.SSCC18.str.len().ne(18).fillna(True)),
              ("WARN_PROMISED_BEFORE_DISPATCH", lambda d: d.PromisedDeliveryDate < d.DispatchDate)]
    elif domain == "warehouse":
        lines = ctx.get("delivery_lines", set())
        R += [("UNKNOWN_MEDICINE", lambda d: ~d.MedicineID.isin(med)),
              ("UNKNOWN_BATCH", lambda d: ~d.ProductionBatchID.isin(ctx.get("batches", set()))),
              ("UNKNOWN_INBOUND_SHIPMENT_LINE", lambda d: ~(d.InboundShipmentID + "|" + d.InboundShipmentLineNumber.astype(str)).isin(lines)),
              ("NEGATIVE_QUANTITY", lambda d: _neg(d, [c for c in _qty_cols("warehouse", d, ("AdjustmentQuantityPacks", "CycleCountVariancePacks"))])),
              ("NEGATIVE_DAYS_TO_EXPIRY", lambda d: d.DaysToExpiry < 0),
              ("CLOSING_IDENTITY_BROKEN", lambda d: d.ClosingQuantityPacks != (d.OpeningQuantityPacks + d.ReceivedQuantityPacks - d.ShippedQuantityPacks +
               d.TransferInQuantityPacks - d.TransferOutQuantityPacks - d.DamagedQuantityPacks - d.ExpiredQuantityPacks + d.AdjustmentQuantityPacks)),
              ("WARN_EXPIRY_DAYS_MISMATCH", lambda d: (d.BatchExpiryDate - d.SnapshotDate).dt.days != d.DaysToExpiry),
              ("WARN_CLOSING_SPLIT_MISMATCH", lambda d: d.ClosingQuantityPacks != d.AvailableQuantityPacks + d.ReservedQuantityPacks + d.QuarantineQuantityPacks)]
    elif domain == "sales":
        R += [("UNKNOWN_MEDICINE", lambda d: ~d.MedicineID.isin(med)),
              ("UNKNOWN_LOT", lambda d: ~d.WarehouseLotID.isin(ctx.get("lots", set()))),
              ("UNKNOWN_BATCH", lambda d: ~d.ProductionBatchID.isin(ctx.get("batches", set()))),
              ("NON_POSITIVE_QUANTITY", lambda d: d.QuantitySoldPacks <= 0),
              ("NON_POSITIVE_PRICE", lambda d: d.UnitRetailPriceUSD <= 0),
              ("NEGATIVE_AMOUNT", lambda d: (d.NetSalesAmountUSD < 0) | (d.GrossSalesAmountUSD < 0) | (d.DiscountAmountUSD < 0)),
              ("NEGATIVE_DAYS_TO_EXPIRY_AT_SALE", lambda d: d.DaysToExpiryAtSale < 0),
              ("INVALID_FLAG_VALUE", lambda d: ~d.ReturnFlag.isin(YN) | ~d.PrescriptionRequiredFlag.isin(YN)),
              ("WARN_GROSS_IDENTITY", lambda d: (d.QuantitySoldPacks * d.UnitRetailPriceUSD - d.GrossSalesAmountUSD).abs() > 0.011),
              ("WARN_NET_IDENTITY", lambda d: (d.GrossSalesAmountUSD - d.DiscountAmountUSD - d.NetSalesAmountUSD).abs() > 0.011),
              ("WARN_SALE_BEFORE_DELIVERY", lambda d: d.SalesDate < d.PharmacyDeliveryDate)]
    elif domain == "hospital":
        R += [("UNKNOWN_MEDICINE", lambda d: ~d.MedicineID.isin(med)),
              ("NEGATIVE_QUANTITY", lambda d: _neg(d, _qty_cols("hospital", d)) | (d.StockoutDays < 0)),
              ("MONTH_NOT_FIRST_DAY", lambda d: d.DemandMonth.dt.day != 1),
              ("WARN_REQUESTED_LT_APPROVED", lambda d: d.RequestedQuantityPacks < d.ApprovedQuantityPacks),
              ("WARN_STOCK_IDENTITY", lambda d: d.ClosingStockPacks != d.OpeningStockPacks + d.ReceivedQuantityPacks - d.DispensedQuantityPacks - d.WastageQuantityPacks)]
    elif domain == "iot":
        R += [("TEMPERATURE_IMPOSSIBLE", lambda d: (d.TemperatureC < -40) | (d.TemperatureC > 60)),
              ("HUMIDITY_OUT_OF_RANGE", lambda d: (d.RelativeHumidityPct < 0) | (d.RelativeHumidityPct > 100)),
              ("NO_ASSET_LINK", lambda d: d.ShipmentID.isna() & d.StorageZoneID.isna()),
              ("UNKNOWN_SHIPMENT", lambda d: d.ShipmentID.notna() & ~d.ShipmentID.isin(ctx.get("shipments", set()))),
              ("INVALID_FLAG_VALUE", lambda d: ~d.TemperatureBreachFlag.isin(YN) | ~d.HumidityBreachFlag.isin(YN) | ~d.ThresholdBreachFlag.isin(YN)),
              ("NEGATIVE_SHOCK", lambda d: d.ShockG < 0),
              ("WARN_NEGATIVE_LATENCY", lambda d: d.DataLatencySeconds < 0)]
    return R


def business_key(typed, bk):
    """Canonical text key; must match the SQL expression used to load existing keys in loader.build_ctx."""
    parts = []
    for b in bk:
        s = typed[b]
        parts.append(s.dt.strftime("%Y-%m-%d") if str(s.dtype).startswith("datetime") else s.astype(str))
    out = parts[0]
    for p in parts[1:]:
        out = out + "|" + p
    return out


def validate(df_raw, domain, ctx):
    """Return (typed_df, reject_mask, reasons Series[list], rule_stats list, null_counts dict)."""
    typed, cast_fail = cast_frame(df_raw, domain)
    n = len(typed)
    reasons = [[] for _ in range(n)]
    stats = []

    def flag(mask, rule, severity):
        mask = mask.fillna(False).to_numpy(dtype=bool) if hasattr(mask, "fillna") else np.asarray(mask, dtype=bool)
        stats.append((rule, severity, n, int(mask.sum())))
        if severity == "REJECT":
            for i in np.flatnonzero(mask):
                reasons[i].append(rule)
        return mask

    for col, bad in cast_fail.items():
        if bad.any():
            flag(bad, f"INVALID_TYPE:{col}", "REJECT")
    for col in REQUIRED[domain]:
        flag(typed[col].isna(), f"MISSING:{col}", "REJECT")
    bk = DICT[domain]["bk"]
    key = business_key(typed, bk)
    existing = ctx.get("existing_bk", set())
    dup = key.duplicated(keep="first") | key.isin(existing)
    flag(dup, "DUPLICATE_BUSINESS_KEY", "REJECT")
    for name, fn in build_rules(domain, ctx):
        try:
            m = fn(typed)
        except Exception as e:  # a broken rule must never silently pass data
            raise RuntimeError(f"DQ rule {name} failed: {e}")
        flag(m, name, "WARN" if name.startswith("WARN_") else "REJECT")
    reject = np.array([bool(r) for r in reasons])
    nulls = {c["column"]: int(typed[c["column"]].isna().sum()) for c in columns(domain)}
    return typed, reject, reasons, stats, nulls, key
