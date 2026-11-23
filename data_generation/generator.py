"""Deterministic, stateful synthetic data generator for all 7 source domains.

One cycle = one calendar month after the data cut-off (cycle 1 = Jan 2026). State is rebuilt from the base CSVs plus all earlier
generated cycles, so cycles must be generated in order and are append-only. Every generated record is SYNTHETIC; the manifest records
the seed and deliberately injected scenarios (price change, hospital growth, in-transit temperature excursion).

Relationship rules enforced by construction (and re-checked by the ingestion DQ rules):
 sales -> pharmacy delivery -> warehouse lot -> delivery line -> manufacturing batch -> medicine
 shipped total per batch == released quantity; received = shipped - damaged - short; OTIF = on-time AND in-full
 warehouse closing = opening + received - shipped + in - out - damaged - expired + adjustment = available + reserved + quarantine
 hospital closing = opening + received - dispensed - wastage; IoT flags derived from medicine/zone thresholds
"""
import argparse, calendar, json, math
from datetime import date, datetime, timedelta
from pathlib import Path
import numpy as np
import pandas as pd
from config import settings
from config.data_dictionary import DICT, raw_columns

BASE = Path(settings.RAW_DIR)
CUTOFF = date(2025, 12, 31)
SHOCK_G = settings.RULES["shock_threshold_g"]


def month_bounds(cycle):
    y, m = 2026, 1 + (cycle - 1)
    y += (m - 1) // 12; m = (m - 1) % 12 + 1
    return date(y, m, 1), date(y, m, calendar.monthrange(y, m)[1])


def read_domain(domain, upto_cycle):
    parts = [pd.read_csv(BASE / DICT[domain]["file"], dtype=str, keep_default_na=False)]
    stem = Path(DICT[domain]["file"]).stem
    for c in range(1, upto_cycle):
        p = settings.GENERATED_DIR / f"cycle_{c:02d}" / f"{stem}_cycle{c:02d}.csv"
        if p.exists():
            parts.append(pd.read_csv(p, dtype=str, keep_default_na=False))
    return pd.concat(parts, ignore_index=True)


def fnum(s):
    return pd.to_numeric(s, errors="coerce")


def d2s(d):  # ISO date
    return d.isoformat()


def mdy(d):
    return f"{d.month}/{d.day}/{d.year}"


def gs1_check(s17):
    t = sum(int(c) * (3 if i % 2 == 0 else 1) for i, c in enumerate(s17))
    return (10 - t % 10) % 10


def add_months_days(d, months):  # source rule: expiry = release + shelf_life_months x 30 days
    return d + timedelta(days=30 * months)


class Gen:
    def __init__(self, cycle, seed=42, inject=True):
        self.cycle, self.inject = cycle, inject
        self.rng = np.random.default_rng(seed * 1000 + cycle)
        self.start, self.end = month_bounds(cycle)
        self.days = [self.start + timedelta(days=i) for i in range((self.end - self.start).days + 1)]
        self.manifest = {"cycle": cycle, "seed": seed, "period": [d2s(self.start), d2s(self.end)], "scenarios": [], "rows": {}}
        self.load_state()

    # ------------------------------------------------------------------ state
    def load_state(self):
        c = self.cycle
        self.master = read_domain("master", c)
        self.master["EffectiveFromDate"] = pd.to_datetime(self.master.EffectiveFromDate)
        cur = self.master.sort_values("EffectiveFromDate").groupby("MedicineID").tail(1).set_index("MedicineID")
        for col in ["UnitManufacturingCostUSD", "WholesalePriceUSD", "RecommendedRetailPriceUSD", "ShelfLifeMonths", "StandardBatchSizePacks",
                    "ManufacturingLeadTimeDays", "SafetyStockDays", "StorageMinTempC", "StorageMaxTempC", "MaxHumidityPct"]:
            cur[col] = fnum(cur[col])
        self.med = cur
        self.mfg = read_domain("manufacturing", c)
        self.dlv = read_domain("delivery", c)
        self.wh = read_domain("warehouse", c)
        self.sales = read_domain("sales", c)
        self.hosp = read_domain("hospital", c)
        self.iot = read_domain("iot", c)
        self.ctr = {
            "mo": int(self.mfg.ManufacturingOrderID.str[-5:].astype(int).max()),
            "shp": int(self.dlv.ShipmentID.str[-7:].astype(int).max()),
            "lot": int(self.wh.WarehouseLotID.str[-7:].astype(int).max()),
            "inv": int(self.wh.InventorySnapshotID.str[-9:].astype(int).max()),
            "sale": int(self.sales.SalesTransactionID.str[-9:].astype(int).max()),
            "pho": int(self.sales.PharmacyOrderID.str[-7:].astype(int).max()),
            "rx": int(self.sales.PrescriptionID[self.sales.PrescriptionID != ""].str[-9:].astype(int).max()),
            "hdem": int(self.hosp.HospitalDemandRecordID.str[-8:].astype(int).max()),
            "iot": int(self.iot.SensorReadingID.str[-10:].astype(int).max()),
        }

    # ------------------------------------------------------------------ manufacturing
    def gen_manufacturing(self):
        rng, m, base = self.rng, self.med, self.mfg
        n = int(rng.integers(16, 21))
        # demand-aware: favour medicines whose total sellable stock is low relative to outbound (state from WMS history)
        w = self.wh.copy()
        w["SnapshotDate"] = pd.to_datetime(w.SnapshotDate)
        last_day = w.SnapshotDate.max()
        stock = w[w.SnapshotDate == last_day].groupby("MedicineID").ClosingQuantityPacks.apply(lambda s: fnum(s).sum())
        outb = w[w.SnapshotDate > last_day - pd.Timedelta(days=30)].groupby("MedicineID").ShippedQuantityPacks.apply(lambda s: fnum(s).sum()) / 30
        doi = (stock.reindex(m.index).fillna(0) / outb.reindex(m.index).replace(0, np.nan)).fillna(0)
        weights = 1 + 3 * (doi < 30).astype(float)
        meds = list(rng.choice(m.index, size=n, replace=True, p=(weights / weights.sum()).values))
        cold = list(m.index[m.ColdChainFlag == "Y"])
        meds[0] = cold[(self.cycle - 1) % len(cold)]           # guarantee one cold-chain batch per cycle (needed for cold-chain demo)
        bmf = base.copy()
        for col in ["ActualQuantityPacks", "RunHours", "SetupHours", "DowntimeHours", "CostPerReleasedPackUSD", "RejectedQuantityPacks"]:
            bmf[col] = fnum(bmf[col])
        cost_ratio = (bmf.CostPerReleasedPackUSD / bmf.MedicineID.map(m.UnitManufacturingCostUSD)).dropna()
        run_per_pack = (bmf.RunHours / bmf.ActualQuantityPacks).dropna()
        rows = []
        for mid in meds:
            mr = m.loc[mid]
            self.ctr["mo"] += 1
            seq = self.ctr["mo"]
            # a batch enters the feed in the cycle it is RELEASED: pick the release day, then back-calculate the earlier lifecycle dates
            rel = self.start + timedelta(days=int(rng.integers(0, (self.end - self.start).days - 2)))
            qs = rel - timedelta(days=int(rng.choice([1, 2, 3, 3, 3, 4, 5, 8, 15])))
            ac = qs - timedelta(days=1)
            as_ = ac - timedelta(days=int(rng.integers(5, 27)))
            ps = as_ - timedelta(days=int(rng.choice([0, 0, 0, 0, 1, 2, 4])))
            od = ps - timedelta(days=int(rng.integers(3, 9)))
            pc = ps + timedelta(days=int(rng.integers(8, 20)))
            exp = add_months_days(rel, int(mr.ShelfLifeMonths))
            planned = int(mr.StandardBatchSizePacks)
            actual = int(round(planned * rng.uniform(0.985, 1.01)))
            q = rng.choice(["Passed", "Conditional pass", "Failed"], p=[0.965, 0.025, 0.010])
            rejected = int(round(actual * rng.uniform(0.005, 0.035)))
            released = actual - rejected
            status = "Released"
            if q == "Conditional pass":
                released = int(released - round(actual * rng.uniform(0.001, 0.01)))
            if q == "Failed":
                status, rejected, released = "Rejected", actual, 0
            delay = max(0, (ac - pc).days)
            cpp = float(mr.UnitManufacturingCostUSD) * float(rng.choice(cost_ratio.values))
            total = round(cpp * max(released, 1), 2) if released else round(actual * float(mr.UnitManufacturingCostUSD) * float(rng.choice(cost_ratio.values)), 2)
            lab = round(total * rng.uniform(0.04, 0.06), 2); mat = round(total * rng.uniform(0.72, 0.77), 2); ovh = round(total - lab - mat, 2)
            ctx = bmf.sample(1, random_state=int(rng.integers(1e9))).iloc[0]
            plant = mr.PrimaryPlantID
            rows.append(dict(
                ManufacturingOrderID=f"MO-{od.year}-{seq:05d}", ProductionBatchID=f"B{str(od.year)[2:]}-{plant}-{seq:06d}", MedicineID=mid, GTIN14=mr.GTIN14, PlantID=plant,
                OrderDate=d2s(od), DemandSignalSource=ctx.DemandSignalSource, PlanningRunType=ctx.PlanningRunType, ManufacturingPriority=ctx.ManufacturingPriority,
                PlannedStartDate=d2s(ps), PlannedCompletionDate=d2s(pc), ActualStartDate=d2s(as_), ActualCompletionDate=d2s(ac),
                PlannedQuantityPacks=planned, ActualQuantityPacks=actual, RejectedQuantityPacks=rejected, ReleasedQuantityPacks=released,
                YieldPct=round(100 * released / actual, 2), BatchStatus=status, QualityTestStatus=q, QualitySampleDate=d2s(qs), BatchReleaseDate=d2s(rel), ExpiryDate=d2s(exp),
                StandardBatchSizePacks=planned, ManufacturingLeadTimeDays=int(mr.ManufacturingLeadTimeDays),
                SetupHours=round(float(ctx.SetupHours), 1), RunHours=round(actual * float(rng.choice(run_per_pack.values)), 1), DowntimeHours=round(float(ctx.DowntimeHours), 1),
                DelayDays=delay, DelayReason=(rng.choice([r for r in bmf.DelayReason.unique() if r != "None"]) if delay > 0 and rng.random() < 0.55 else "None"),
                LaborCostUSD=lab, MaterialCostUSD=mat, OverheadCostUSD=ovh, TotalManufacturingCostUSD=round(lab + mat + ovh, 2),
                CostPerReleasedPackUSD=(round((lab + mat + ovh) / released, 4) if released else ""),
                DeviationFlag=("Y" if rng.random() < 0.21 else "N"), DeviationCategory="None", SourceSystem=ctx.SourceSystem,
                RecordCreatedTimestampUTC=f"{d2s(rel)}T06:00:00Z"))
        df = pd.DataFrame(rows)
        dev = df.DeviationFlag == "Y"
        df.loc[dev, "DeviationCategory"] = rng.choice([c for c in bmf.DeviationCategory.unique() if c != "None"], size=int(dev.sum()))
        self.new_mfg = df
        return df

    # ------------------------------------------------------------------ delivery
    def gen_delivery(self):
        rng, base = self.rng, self.dlv.copy()
        for c in ["DistanceMiles", "TransitHours", "FreightCostPerPackUSD", "ShippedQuantityPacks"]:
            base[c] = fnum(base[c])
        for c in ["DispatchDate", "PromisedDeliveryDate", "ActualDeliveryDate"]:
            base[c + "_d"] = pd.to_datetime(base[c])
        base["delta"] = (base.ActualDeliveryDate_d - base.PromisedDeliveryDate_d).dt.days
        base["lead"] = (base.PromisedDeliveryDate_d - base.DispatchDate_d).dt.days
        wh_attr = base.drop_duplicates("DestinationWarehouseID").set_index("DestinationWarehouseID")
        car_attr = base.drop_duplicates("CarrierID").set_index("CarrierID")
        wh_share = base.DestinationWarehouseID.value_counts(normalize=True)
        const = base.iloc[0]
        lines = []
        mf = self.new_mfg[self.new_mfg.BatchStatus == "Released"]
        for _, b in mf.iterrows():
            is_cold = self.med.loc[b.MedicineID, "ColdChainFlag"] == "Y"
            k = 1 if is_cold else int(rng.choice([1, 2, 3], p=[0.22, 0.54, 0.24]))
            # in the WMS only WH006 (cold-chain hub) has 2-8C zones, so cold-chain batches are routed there
            whs = ["WH006"] if is_cold else list(rng.choice(wh_share.index, size=k, replace=False, p=(wh_share / wh_share.sum()).values))
            parts = rng.dirichlet(np.ones(k) * 4)
            q = [int(round(b.ReleasedQuantityPacks * p)) for p in parts]; q[-1] = int(b.ReleasedQuantityPacks - sum(q[:-1]))
            cold = self.med.loc[b.MedicineID, "ColdChainFlag"] == "Y"
            for wid, qty in zip(whs, q):
                lines.append(dict(batch=b, wid=wid, qty=qty, cold=cold))
        # group lines into shipments (a few multi-line shipments share plant, warehouse and cold flag)
        ships, used = [], set()
        for i, l in enumerate(lines):
            if i in used:
                continue
            grp = [i]; used.add(i)
            for j in range(i + 1, len(lines)):
                if len(grp) < 3 and j not in used and lines[j]["wid"] == l["wid"] and lines[j]["batch"].PlantID == l["batch"].PlantID and lines[j]["cold"] == l["cold"] and rng.random() < 0.35:
                    grp.append(j); used.add(j)
            ships.append(grp)
        rows = []
        cold_carriers = base[base.ColdChainRequiredFlag == "Y"].CarrierID.unique()
        amb_carriers = base[base.ColdChainRequiredFlag == "N"].CarrierID.unique()
        self.new_shipments = []
        for grp in ships:
            self.ctr["shp"] += 1
            sid = f"MFG-SHP-{self.ctr['shp']:07d}"
            ls = [lines[g] for g in grp]
            cold = ls[0]["cold"]
            car = rng.choice(cold_carriers if cold else amb_carriers)
            ca = car_attr.loc[car]; wid = ls[0]["wid"]; plant = ls[0]["batch"].PlantID
            sub = base[(base.OriginPlantID == plant) & (base.DestinationWarehouseID == wid) & (base.CarrierID == car)]
            if sub.empty:
                sub = base[(base.OriginPlantID == plant) & (base.DestinationWarehouseID == wid)]
            s = sub.sample(1, random_state=int(rng.integers(1e9))).iloc[0]
            rel = max(pd.Timestamp(l["batch"].BatchReleaseDate) for l in ls).date()
            disp = rel + timedelta(days=int(rng.integers(1, 4)))
            lead = int(rng.choice(base[base.CarrierID == car].lead.values))
            prom = disp + timedelta(days=lead)
            delta = int(rng.choice(base[base.CarrierID == car].delta.values))
            act = prom + timedelta(days=delta)
            if act < disp:
                act = disp + timedelta(days=1)
            on_time = act <= prom
            serial = self.ctr["shp"]
            sscc17 = f"09506001000800{serial:03d}"[:17] if False else f"0950600100080{serial:04d}"
            sscc = sscc17 + str(gs1_check(sscc17))
            seal = f"SEAL-{800000 + serial:08d}"
            inject_exc = False
            for ln, l in enumerate(ls, 1):
                b = l["batch"]; qty = l["qty"]
                dmg = int(round(qty * rng.uniform(0.003, 0.02))) if rng.random() < 0.033 else 0
                sht = int(round(qty * rng.uniform(0.003, 0.02))) if rng.random() < 0.026 else 0
                rec = qty - dmg - sht
                in_full = rec == qty
                reason = "None"
                if dmg: reason = "Handling damage"
                elif sht: reason = "Quantity shortage"
                elif not on_time: reason = rng.choice(["Traffic disruption", "Severe weather", "Delivery appointment missed", "Carrier capacity delay"])
                fpp = round(float(sub.FreightCostPerPackUSD.sample(1, random_state=int(rng.integers(1e9))).iloc[0]) * rng.uniform(0.92, 1.08), 4)
                rows.append(dict(
                    ShipmentID=sid, ShipmentLineNumber=ln, SSCC18=sscc, ManufacturingOrderID=b.ManufacturingOrderID, ProductionBatchID=b.ProductionBatchID,
                    MedicineID=b.MedicineID, GTIN14=self.med.loc[b.MedicineID, "GTIN14"], OriginPlantID=plant, OriginPlantGLN=s.OriginPlantGLN, OriginPlantName=s.OriginPlantName,
                    DestinationWarehouseID=wid, DestinationWarehouseGLN=wh_attr.loc[wid, "DestinationWarehouseGLN"], DestinationWarehouseName=wh_attr.loc[wid, "DestinationWarehouseName"],
                    DestinationCity=wh_attr.loc[wid, "DestinationCity"], DestinationState=wh_attr.loc[wid, "DestinationState"], DestinationCountryCode="US",
                    CarrierID=car, CarrierName=ca.CarrierName, TransportMode=ca.TransportMode, ColdChainRequiredFlag="Y" if cold else "N",
                    DispatchDate=d2s(disp), PromisedDeliveryDate=d2s(prom), ActualDeliveryDate=d2s(act), ShipmentStatus="Delivered",
                    ShippedQuantityPacks=qty, ReceivedQuantityPacks=rec, DamagedQuantityPacks=dmg, ShortQuantityPacks=sht,
                    DistanceMiles=int(s.DistanceMiles), TransitHours=int(s.TransitHours),
                    OnTimeDeliveryFlag="Y" if on_time else "N", InFullDeliveryFlag="Y" if in_full else "N", OTIFFlag="Y" if (on_time and in_full) else "N",
                    FreightCostUSD=round(fpp * qty, 2), FreightCostPerPackUSD=fpp, SealNumber=seal, TemperatureMonitoringRequiredFlag="Y",
                    TemperatureExcursionFlag="N", ProofOfDeliveryFlag="Y", DeliveryExceptionReason=reason, EPCISEventType=const.EPCISEventType, SourceSystem=const.SourceSystem))
            self.new_shipments.append(dict(sid=sid, cold=cold, disp=disp, hours=int(s.TransitHours), plant=plant, wid=wid, sscc=sscc))
        df = pd.DataFrame(rows)
        # scenario (cycle>=2): one cold shipment suffers a temperature excursion in transit => source flag 'Y' (SYNTHETIC)
        self.incident_ship = None
        if self.inject and self.cycle >= 2:
            cands = [s for s in self.new_shipments if s["cold"]] or self.new_shipments
            self.incident_ship = cands[0]["sid"]
            df.loc[df.ShipmentID == self.incident_ship, "TemperatureExcursionFlag"] = "Y"
            self.incident_manifest = {"type": "injected_transit_temperature_excursion", "shipment": self.incident_ship, "synthetic": True,
                                      "note": "history has zero in-transit temperature excursions; injected so the cold-chain dashboard can be demonstrated"}
            self.manifest["scenarios"].append(self.incident_manifest)
        self.new_dlv = df
        return df

    # ------------------------------------------------------------------ warehouse
    def gen_warehouse(self):
        rng = self.rng
        w = self.wh.copy()
        for c in ["OpeningQuantityPacks", "ClosingQuantityPacks", "ShippedQuantityPacks", "AllocatedBinCapacityPacks", "DaysToExpiry"]:
            w[c] = fnum(w[c])
        w["SnapshotDate"] = pd.to_datetime(w.SnapshotDate)
        last = w.sort_values("SnapshotDate").groupby("WarehouseLotID").tail(1)
        active = last[(last.ClosingQuantityPacks > 0) & (~last.InventoryStatus.isin(["Depleted", "Expired"]))]
        lots = {}
        recent = w[w.SnapshotDate > w.SnapshotDate.max() - pd.Timedelta(days=14)].groupby("WarehouseLotID").ShippedQuantityPacks.mean()
        for _, r in active.iterrows():
            lots[r.WarehouseLotID] = dict(lot=r.WarehouseLotID, med=r.MedicineID, batch=r.ProductionBatchID, wh=r.WarehouseID, zone=r.StorageZoneID, ship=r.InboundShipmentID,
                line=int(r.InboundShipmentLineNumber), expiry=pd.Timestamp(r.BatchExpiryDate).date(), closing=int(r.ClosingQuantityPacks), qdays=0 if r.InventoryStatus != "Quarantined" else 1,
                rate=float(max(recent.get(r.WarehouseLotID, 40), 5)), bin=int(r.AllocatedBinCapacityPacks), gtin=r.GTIN14, whgln=r.WarehouseGLN, whname=r.WarehouseName,
                cond=r.StorageCondition, started=True)
        zones = w[["WarehouseID", "StorageZoneID"]].drop_duplicates()
        zones["type"] = zones.StorageZoneID.str.extract(r"-(AMB|COLD)-")[0]
        have = set(w.InboundShipmentID + "|" + w.InboundShipmentLineNumber.astype(str))
        dl = pd.concat([self.dlv, self.new_dlv], ignore_index=True)
        dl["act"] = pd.to_datetime(dl.ActualDeliveryDate)
        dl["key"] = dl.ShipmentID + "|" + dl.ShipmentLineNumber.astype(str)
        pending = dl[(~dl.key.isin(have)) & (dl.act <= pd.Timestamp(self.end))].sort_values("act")
        recv_by_day = {}
        for _, r in pending.iterrows():
            recv_by_day.setdefault(max(r.act.date(), self.start), []).append(r)
        out, new_lots = [], []
        pick_acc = lambda: round(float(np.clip(rng.normal(98.75, 0.55), 97.5, 100)), 2)
        bw = self.wh.drop_duplicates("WarehouseID").set_index("WarehouseID")
        for day in self.days:
            for r in recv_by_day.get(day, []):                       # goods receipt -> new lot (quarantined 2-3 days)
                self.ctr["lot"] += 1
                ztype = "COLD" if r.ColdChainRequiredFlag == "Y" else "AMB"
                zl = zones[(zones.WarehouseID == r.DestinationWarehouseID) & (zones.type == ztype)].StorageZoneID.values
                mb = self.mfg[self.mfg.ProductionBatchID == r.ProductionBatchID]
                exp = pd.Timestamp(mb.ExpiryDate.iloc[0] if len(mb) else self.new_mfg[self.new_mfg.ProductionBatchID == r.ProductionBatchID].ExpiryDate.iloc[0]).date()
                recq = int(r.ReceivedQuantityPacks)
                lot = dict(lot=f"WHLOT-{self.ctr['lot']:07d}", med=r.MedicineID, batch=r.ProductionBatchID, wh=r.DestinationWarehouseID, zone=str(rng.choice(zl)),
                           ship=r.ShipmentID, line=int(r.ShipmentLineNumber), expiry=exp, closing=0, qdays=int(rng.integers(2, 4)), rate=max(recq / float(rng.uniform(60, 160)), 5),
                           bin=int(math.floor(recq * 1.16 / 100) * 100), gtin=r.GTIN14, whgln=r.DestinationWarehouseGLN, whname=r.DestinationWarehouseName,
                           cond="2-8 C" if ztype == "COLD" else "15-25 C", started=False, recq=recq)
                lots[lot["lot"]] = lot; new_lots.append(lot["lot"])
            for lid in list(lots):
                L = lots[lid]
                self.ctr["inv"] += 1
                dte = (L["expiry"] - day).days
                row = dict(InventorySnapshotID=f"INV-{self.ctr['inv']:09d}", SnapshotDate=d2s(day), WarehouseLotID=lid, InboundShipmentID=L["ship"], InboundShipmentLineNumber=L["line"],
                           ProductionBatchID=L["batch"], MedicineID=L["med"], GTIN14=L["gtin"], WarehouseID=L["wh"], WarehouseGLN=L["whgln"], WarehouseName=L["whname"],
                           StorageZoneID=L["zone"], StorageCondition=L["cond"], BatchExpiryDate=d2s(L["expiry"]), DaysToExpiry=max(dte, 0),
                           CycleCountPerformedFlag="N", CycleCountVariancePacks=0, DockToStockHours="", OrderPickingAccuracyPct="",
                           AllocatedBinCapacityPacks=L["bin"], SourceSystem="WMS_DAILY_SNAPSHOT",
                           FEFOComplianceFlag="N" if rng.random() < 0.0357 else "Y", StockoutFlag="N", NearExpiryFlag="N",
                           TransferInQuantityPacks=0, TransferOutQuantityPacks=0, DamagedQuantityPacks=0, ExpiredQuantityPacks=0, AdjustmentQuantityPacks=0,
                           PickedQuantityPacks=0, ShippedQuantityPacks=0, ReceivedQuantityPacks=0, PutawayQuantityPacks=0, ReservedQuantityPacks=0, AvailableQuantityPacks=0,
                           QuarantineQuantityPacks=0, OpeningQuantityPacks=L["closing"])
                done = False
                if not L["started"]:                                           # receipt day
                    recq = L["recq"]; dmg = int(round(recq * rng.uniform(0.0003, 0.002)))
                    row.update(ReceivedQuantityPacks=recq, DamagedQuantityPacks=dmg, PutawayQuantityPacks=recq - dmg, QuarantineQuantityPacks=recq - dmg,
                               ClosingQuantityPacks=recq - dmg, InventoryStatus="Quarantined", WarehouseActivityStatus="Receive and putaway",
                               DockToStockHours=round(float(rng.uniform(5, 15)), 1))
                    L["closing"], L["started"], L["qdays"] = recq - dmg, True, L["qdays"] - 1
                elif dte <= 0:                                                 # expiry disposal
                    row.update(ExpiredQuantityPacks=L["closing"], ClosingQuantityPacks=0, InventoryStatus="Expired", WarehouseActivityStatus="Expiry disposal pending",
                               StockoutFlag="Y", DaysToExpiry=0)
                    done = True
                elif L["qdays"] > 0:                                           # still quarantined
                    cc = rng.random() < 0.033
                    row.update(QuarantineQuantityPacks=L["closing"], ClosingQuantityPacks=L["closing"], InventoryStatus="Quarantined",
                               WarehouseActivityStatus="Cycle count" if cc else "Storage monitoring", CycleCountPerformedFlag="Y" if cc else "N")
                    L["qdays"] -= 1
                else:                                                          # pick & dispatch
                    op = L["closing"]
                    ship = int(round(L["rate"] * float(rng.lognormal(0, 0.3))))
                    tin = int(round(op * rng.uniform(0.002, 0.02))) if rng.random() < 0.0031 else 0
                    tout = int(round(op * rng.uniform(0.002, 0.02))) if rng.random() < 0.0061 else 0
                    dmg = int(round(op * rng.uniform(0.0005, 0.004))) if rng.random() < 0.0110 else 0
                    adj = int(rng.integers(-5, 6)) if rng.random() < 0.004 else 0
                    closing = op - ship + tin - tout - dmg + adj
                    if closing <= 0 or ship >= op:                              # depletion day
                        ship, tin, tout, dmg, adj, closing, pick = op, 0, 0, 0, 0, 0, 0
                        row.update(InventoryStatus="Depleted", StockoutFlag="Y" if rng.random() < 0.644 else "N")
                        done = True
                    else:
                        pick = int(round(min(ship, ship * float(np.clip(rng.normal(0.966, 0.05), 0.7, 1.0)))))
                        res = int(round(closing * float(np.clip(rng.normal(0.10, 0.035), 0.02, 0.25))))
                        near = dte <= settings.RULES["near_expiry_source_days"]
                        row.update(InventoryStatus="Near expiry" if near else "Available", NearExpiryFlag="Y" if near else "N", ReservedQuantityPacks=res,
                                   AvailableQuantityPacks=closing - res)
                    cc = rng.random() < 0.035
                    row.update(ShippedQuantityPacks=ship, PickedQuantityPacks=pick, TransferInQuantityPacks=tin, TransferOutQuantityPacks=tout, DamagedQuantityPacks=dmg,
                               AdjustmentQuantityPacks=adj, ClosingQuantityPacks=closing, OrderPickingAccuracyPct=pick_acc(), WarehouseActivityStatus="Pick and dispatch",
                               CycleCountPerformedFlag="Y" if cc else "N", CycleCountVariancePacks=int(rng.choice([-3, -2, -1, 1, 2])) if cc and rng.random() < 0.1 else 0)
                    L["closing"] = closing
                row["WarehouseTotalCapacityPacks"] = int(fnum(bw.loc[L["wh"], "WarehouseTotalCapacityPacks"]))
                out.append(row)
                if done:
                    del lots[lid]
        cols = raw_columns("warehouse")
        df = pd.DataFrame(out)[cols] if out else pd.DataFrame(columns=cols)
        self.new_wh = df
        self.lot_state_end = lots
        self.new_lot_ids = new_lots
        return df

    # ------------------------------------------------------------------ hospital
    def gen_hospital(self):
        rng = self.rng
        h = self.hosp.copy()
        num = [c for c in raw_columns("hospital") if c.endswith(("Packs", "Days")) or c in ("EstimatedDiseaseCases", "DiseaseRelatedAdmissions", "OutpatientEncounters", "LicensedBeds", "ICUBeds", "AverageOccupancyRatePct", "CatchmentPopulation")]
        for c in num + ["ServiceLevelPct", "DemandTrendIndex"]:
            h[c] = fnum(h[c])
        h["m"] = pd.to_datetime(h.DemandMonth)
        last_m = h.m.max()
        # inventory-driven shortfall risk: serving warehouse currently out of stock for the medicine
        ref_wh = {"CA": "WH004", "NV": "WH004", "TX": "WH003", "FL": "WH005", "GA": "WH005", "IL": "WH002", "MI": "WH002", "PA": "WH001", "NY": "WH001", "MA": "WH006"}
        w = self.wh; lastd = w.SnapshotDate.max()
        stocked = set(zip(w[(w.SnapshotDate == lastd)].MedicineID, w[(w.SnapshotDate == lastd)].WarehouseID))
        rows = []
        cur_close = h[h.m == last_m].set_index(["HospitalID", "MedicineID"]).ClosingStockPacks
        # prior generated month closing (if any) is already part of h; take the latest month per pair
        latest = h.sort_values("m").groupby(["HospitalID", "MedicineID"]).tail(1).set_index(["HospitalID", "MedicineID"])
        for (hid, mid), r in latest.iterrows():
            same = h[(h.HospitalID == hid) & (h.MedicineID == mid)]
            ly = same[same.m.dt.month == self.start.month].sort_values("m").tail(1)
            ly = ly.iloc[0] if len(ly) else r
            recent12 = same.sort_values("m").tail(12).ConsumedQuantityPacks.mean(); prior12 = same.sort_values("m").iloc[-24:-12].ConsumedQuantityPacks.mean() if len(same) > 24 else recent12
            growth = float(np.clip(recent12 / prior12 if prior12 else 1.0, 0.9, 1.15))
            fc = int(round(ly.ForecastDemandPacks * growth * rng.uniform(0.97, 1.03)))
            cons = int(round(fc * float(np.clip(rng.normal(1.0, 0.07), 0.8, 1.25))))
            sr = same.sample(1, random_state=int(rng.integers(1e9))).iloc[0]
            req = int(round(fc * sr.RequestedQuantityPacks / max(sr.ForecastDemandPacks, 1)))
            app = min(req, int(round(req * sr.ApprovedQuantityPacks / max(sr.RequestedQuantityPacks, 1))))
            emerg = int(round(fc * sr.EmergencyRequestQuantityPacks / max(sr.ForecastDemandPacks, 1)))
            disp = int(round(cons * max(sr.DispensedQuantityPacks / max(sr.ConsumedQuantityPacks, 1), 1.0)))
            wast = int(round(cons * sr.WastageQuantityPacks / max(sr.ConsumedQuantityPacks, 1)))
            opening = int(r.ClosingStockPacks)
            short_risk = 0.05 if (mid, ref_wh.get(r.State)) not in stocked else 0.003
            unf, sod, status = 0, 0, "Completed"
            rec = min(app, int(round(app * sr.ReceivedQuantityPacks / max(sr.ApprovedQuantityPacks, 1))))
            need = disp + wast - opening                                 # keep stock non-negative
            if rec < need:
                rec = need; app = max(app, rec); req = max(req, app)
            if rng.random() < short_risk:
                unf = int(round(req * rng.uniform(0.03, 0.15))); sod = int(rng.integers(1, 6)); status = "Partially fulfilled"
                rec2 = max(rec - unf, 0)
                if opening + rec2 - disp - wast >= 0:
                    rec = rec2
                else:
                    unf, sod, status = 0, 0, "Completed"
            closing = opening + rec - disp - wast
            self.ctr["hdem"] += 1
            beds = int(r.LicensedBeds); icu = int(r.ICUBeds)
            if self.inject and self.cycle >= 2 and hid == "HOSP006":    # scenario: hospital expansion (SCD2 demo, SYNTHETIC)
                beds, icu = beds + 30, icu + 4
            rows.append(dict(
                HospitalDemandRecordID=f"HDEM-{self.ctr['hdem']:08d}", DemandMonth=d2s(self.start), HospitalID=hid, HospitalGLN=r.HospitalGLN, HospitalName=r.HospitalName,
                HospitalType=r.HospitalType, HospitalPharmacyID=r.HospitalPharmacyID, City=r.City, State=r.State, CountryCode="US", LicensedBeds=beds, ICUBeds=icu,
                AverageOccupancyRatePct=int(r.AverageOccupancyRatePct), TraumaLevel=r.TraumaLevel, CatchmentPopulation=int(r.CatchmentPopulation), MedicineID=mid,
                GTIN14=r.GTIN14, GenericName=r.GenericName, DiseaseCategory=r.DiseaseCategory, ICD10Category=r.ICD10Category,
                EstimatedDiseaseCases=int(round(ly.EstimatedDiseaseCases * rng.uniform(0.98, 1.04))), DiseaseRelatedAdmissions=int(round(ly.DiseaseRelatedAdmissions * rng.uniform(0.98, 1.04))),
                OutpatientEncounters=int(round(ly.OutpatientEncounters * rng.uniform(0.98, 1.04))), ForecastDemandPacks=fc, RequestedQuantityPacks=req, ApprovedQuantityPacks=app,
                ReceivedQuantityPacks=rec, EmergencyRequestQuantityPacks=emerg, OpeningStockPacks=opening, DispensedQuantityPacks=disp, ConsumedQuantityPacks=cons,
                WastageQuantityPacks=wast, ClosingStockPacks=closing, UnfulfilledDemandPacks=unf, StockoutDays=sod,
                ServiceLevelPct=round(100 * (1 - unf / req), 2) if req else 100, MedicationRequestStatus=status, FormularyStatus=r.FormularyStatus,
                AverageLeadTimeDays=int(r.AverageLeadTimeDays), DemandTrendIndex=round(float(ly.DemandTrendIndex) * rng.uniform(0.98, 1.02), 3), SourceSystem=r.SourceSystem))
        if self.inject and self.cycle >= 2:
            self.manifest["scenarios"].append({"type": "hospital_expansion", "hospital": "HOSP006", "synthetic": True, "note": "beds +30, ICU +4 -> exercises SCD2 on dim_hospital"})
        self.new_hosp = pd.DataFrame(rows)[raw_columns("hospital")]
        return self.new_hosp

    # ------------------------------------------------------------------ master (price change scenario)
    def gen_master(self):
        if not (self.inject and self.cycle >= 2):
            return None
        rng = self.rng
        pick = list(rng.choice(self.med.index, size=2, replace=False))
        base = pd.read_csv(BASE / DICT["master"]["file"], dtype=str, keep_default_na=False).set_index("MedicineID")
        rows = []
        for mid in pick:
            r = base.loc[mid].astype(object).copy()
            cur = self.med.loc[mid]
            r["UnitManufacturingCostUSD"] = round(float(cur.UnitManufacturingCostUSD) * 1.03, 4)
            r["WholesalePriceUSD"] = round(float(cur.WholesalePriceUSD) * 1.04, 4)
            r["RecommendedRetailPriceUSD"] = round(float(cur.RecommendedRetailPriceUSD) * 1.04, 2)
            r["EffectiveFromDate"] = d2s(self.start)
            r["MedicineID"] = mid
            rows.append(r)
        self.manifest["scenarios"].append({"type": "price_change", "medicines": pick, "effective": d2s(self.start), "synthetic": True, "note": "retail/wholesale +4%, cost +3% -> exercises SCD2 on dim_medicine"})
        df = pd.DataFrame(rows).reset_index(drop=True)
        self.med.loc[pick, "UnitManufacturingCostUSD"] = df.UnitManufacturingCostUSD.astype(float).values
        self.med.loc[pick, "WholesalePriceUSD"] = df.WholesalePriceUSD.astype(float).values
        self.med.loc[pick, "RecommendedRetailPriceUSD"] = df.RecommendedRetailPriceUSD.astype(float).values
        self.new_master = df[raw_columns("master")]
        return self.new_master

    # ------------------------------------------------------------------ sales
    def gen_sales(self):
        rng = self.rng
        s = self.sales
        base = s[["PharmacyID", "PharmacyName", "PharmacyType", "PharmacyCity", "PharmacyState", "HospitalID", "PharmacyGLN"]].drop_duplicates("PharmacyID").set_index("PharmacyID")
        gln = pd.read_csv(settings.REFERENCE_DIR / "pharmacy_gln.csv", dtype=str).set_index("PharmacyID").PharmacyGLN
        pw = s.PharmacyID.value_counts(normalize=True)
        # deliveries known so far (base + earlier cycles)
        dl = s.drop_duplicates("PharmacyDeliveryID")[["PharmacyDeliveryID", "PharmacyOrderID", "PharmacyID", "WarehouseLotID", "ProductionBatchID", "MedicineID", "PharmacyDeliveryDate", "DeliveryQuantityPacks", "DeliveryOTIFFlag", "BatchExpiryDate"]].copy()
        dl["d"] = pd.to_datetime(dl.PharmacyDeliveryDate, format="%m/%d/%Y"); dl["q"] = fnum(dl.DeliveryQuantityPacks); dl["exp"] = pd.to_datetime(dl.BatchExpiryDate, format="%m/%d/%Y")
        sold = s.groupby("PharmacyDeliveryID").QuantitySoldPacks.apply(lambda x: fnum(x).sum())
        dl["sold"] = dl.PharmacyDeliveryID.map(sold).fillna(0)
        # new pharmacy deliveries this cycle, drawn from lots physically available (state after the warehouse simulation)
        wnew = self.new_wh
        avail = wnew[(wnew.InventoryStatus.isin(["Available", "Near expiry"]))][["WarehouseLotID", "SnapshotDate", "MedicineID", "ProductionBatchID", "BatchExpiryDate", "AvailableQuantityPacks"]].copy()
        newd = []
        n_new = int(rng.integers(95, 120))
        if len(avail):
            for _ in range(n_new):
                a = avail.iloc[int(rng.integers(len(avail)))]
                ph = rng.choice(pw.index, p=(pw / pw.sum()).values)
                self.ctr["pho"] += 1
                qty = int(rng.choice(dl.q.values) * rng.uniform(0.7, 1.3))
                qty = int(max(min(qty, int(fnum(a.AvailableQuantityPacks)) // 2), 100))
                newd.append(dict(PharmacyDeliveryID=f"PHD-{self.ctr['pho']:07d}", PharmacyOrderID=f"PHO-{self.ctr['pho']:07d}", PharmacyID=ph, WarehouseLotID=a.WarehouseLotID,
                                 ProductionBatchID=a.ProductionBatchID, MedicineID=a.MedicineID, d=pd.Timestamp(a.SnapshotDate) + pd.Timedelta(days=int(rng.integers(0, 8))),
                                 q=qty, DeliveryOTIFFlag="Y" if rng.random() < 0.917 else "N", exp=pd.Timestamp(a.BatchExpiryDate), sold=0))
        dl = pd.concat([dl, pd.DataFrame(newd)], ignore_index=True)
        dl = dl[dl.d <= pd.Timestamp(self.end)]
        # bootstrap pools of joint (segment, payer, payment, promo, ecom, return) behaviour by pharmacy type
        s2 = s.assign(t=s.PharmacyID.map(base.PharmacyType))
        pools = {t: g.sample(min(len(g), 40000), random_state=1) for t, g in s2.groupby("t")}
        promo_rate = {"LOYALTY5": .05, "SEASON5": .05, "ONLINE10": .10, "WELLNESS8": .08, "None": 0.0}
        rows, total = [], int(rng.integers(8200, 9600))
        per_day = rng.multinomial(total, np.ones(len(self.days)) / len(self.days))
        dl_arr = dl.reset_index(drop=True)
        for day, n in zip(self.days, per_day):
            ts_day = pd.Timestamp(day)
            el = dl_arr[(dl_arr.d <= ts_day) & ((dl_arr.exp - ts_day).dt.days >= 9) & (dl_arr.sold < dl_arr.q) & ((ts_day - dl_arr.d).dt.days <= 600)]
            if el.empty or n == 0:
                continue
            wts = el.q.values * np.exp(-(ts_day - el.d).dt.days.values / 150.0); wts = wts / wts.sum()
            pick_idx = rng.choice(el.index, size=n, p=wts)
            for ix in pick_idx:
                d = dl_arr.loc[ix]
                ph = d.PharmacyID; pt = base.loc[ph, "PharmacyType"]
                t = pools[pt].iloc[int(rng.integers(len(pools[pt])))]
                med = self.med.loc[d.MedicineID]
                qty = int(t.QuantitySoldPacks); price = round(float(med.RecommendedRetailPriceUSD), 2)
                gross = round(qty * price, 2); promo = t.PromotionCode if t.PromotionCode in promo_rate else "None"
                disc = round(gross * promo_rate[promo], 2); net = round(gross - disc, 2); tax = round(net * 0.06, 2)
                cogs = round(qty * float(med.WholesalePriceUSD), 2)
                rx = med.name and self.master[self.master.MedicineID == d.MedicineID].PrescriptionClass.iloc[0] == "Prescription"
                self.ctr["sale"] += 1
                if rx: self.ctr["rx"] += 1
                ret = t.ReturnFlag; retq = int(fnum(pd.Series([t.ReturnedQuantityPacks])).iloc[0]) if ret == "Y" else 0
                ts = datetime(day.year, day.month, day.day) + timedelta(seconds=int(rng.integers(6 * 3600, 22 * 3600)))
                dl_arr.at[ix, "sold"] = d.sold + qty
                rows.append(dict(
                    SalesTransactionID=f"SALE-{self.ctr['sale']:09d}", SalesDate=mdy(day), SalesTimestampUTC=ts.strftime("%Y-%m-%dT%H:%M:%SZ"), SalesChannel=t.SalesChannel,
                    PharmacyID=ph, PharmacyGLN=gln.get(ph, ""), PharmacyName=base.loc[ph, "PharmacyName"], PharmacyType=pt, HospitalID=base.loc[ph, "HospitalID"],
                    PharmacyCity=base.loc[ph, "PharmacyCity"], PharmacyState=base.loc[ph, "PharmacyState"], CountryCode="US", PharmacyOrderID=d.PharmacyOrderID,
                    PharmacyDeliveryID=d.PharmacyDeliveryID, PharmacyDeliveryDate=mdy(d.d.date()), DeliveryQuantityPacks=int(d.q), DeliveryOTIFFlag=d.DeliveryOTIFFlag,
                    WarehouseLotID=d.WarehouseLotID, SourceWarehouseID="", ProductionBatchID=d.ProductionBatchID, MedicineID=d.MedicineID, GTIN14=med.GTIN14,
                    DiseaseCategory="", GenericName="", BatchExpiryDate=mdy(d.exp.date()), DaysToExpiryAtSale=(d.exp.date() - day).days, QuantitySoldPacks=qty,
                    UnitRetailPriceUSD=price, GrossSalesAmountUSD=gross, DiscountAmountUSD=disc, NetSalesAmountUSD=net, SalesTaxUSD=tax, CostOfGoodsSoldUSD=cogs,
                    GrossMarginUSD=round(net - cogs, 2), PromotionCode=promo, PrescriptionRequiredFlag="Y" if rx else "N", PrescriptionID=f"RX-{self.ctr['rx']:09d}" if rx else "",
                    CustomerSegment=t.CustomerSegment, PayerType=t.PayerType, PaymentMethod=t.PaymentMethod, EcommerceDeliveryStatus=t.EcommerceDeliveryStatus,
                    ReturnFlag=ret, ReturnedQuantityPacks=retq, SaleStatus=t.SaleStatus, SourceSystem=t.SourceSystem))
        df = pd.DataFrame(rows)
        # fill redundant copies from master/lot so the raw file is complete
        mm = self.master.drop_duplicates("MedicineID", keep="last").set_index("MedicineID")
        wl = self.wh.drop_duplicates("WarehouseLotID").set_index("WarehouseLotID").WarehouseID
        wl_new = self.new_wh.drop_duplicates("WarehouseLotID").set_index("WarehouseLotID").WarehouseID
        df["DiseaseCategory"] = df.MedicineID.map(mm.DiseaseCategory); df["GenericName"] = df.MedicineID.map(mm.GenericName)
        df["SourceWarehouseID"] = df.WarehouseLotID.map(wl_new).fillna(df.WarehouseLotID.map(wl))
        self.new_sales = df[raw_columns("sales")]
        return self.new_sales

    # ------------------------------------------------------------------ IoT
    def gen_iot(self):
        rng = self.rng
        io = self.iot
        for c in ["TemperatureC", "RelativeHumidityPct", "ShockG", "Latitude", "Longitude", "EventSequenceNumber"]:
            io[c] = fnum(io[c])
        io["ts"] = pd.to_datetime(io.EventTimestampUTC.str.replace("Z", "", regex=False))
        zone_rows = io[io.AssetType == "WarehouseZone"]
        tr = io[io.AssetType == "Shipment"]
        zinfo = zone_rows.groupby("StorageZoneID").agg(dev=("DeviceID", "first"), wh=("WarehouseID", "first"), lat=("Latitude", "mean"), lon=("Longitude", "mean"),
                                                        mn=("StorageMinTempC", "first"), mx=("StorageMaxTempC", "first"), hm=("MaxHumidityPct", "first"))
        zinfo["whgln"] = ""
        seq = io.groupby("DeviceID").EventSequenceNumber.max().to_dict()
        const = io.iloc[0]
        meas = ["TemperatureC", "RelativeHumidityPct", "ShockG", "DoorOpenFlag", "BatteryLevelPct", "SignalStrengthDbm", "ReadingQuality", "DataLatencySeconds", "LateArrivalFlag"]
        def pool(df): return df[meas].reset_index(drop=True)
        brk = lambda df: (df.TemperatureBreachFlag == "Y")
        P = {"wz_cold": pool(zone_rows[(zone_rows.StorageMinTempC == "2") & ~brk(zone_rows)]), "wz_amb": pool(zone_rows[(zone_rows.StorageMinTempC == "15") & ~brk(zone_rows)]),
             "wz_cold_b": pool(zone_rows[(zone_rows.StorageMinTempC == "2") & brk(zone_rows)]), "wz_amb_b": pool(zone_rows[(zone_rows.StorageMinTempC == "15") & brk(zone_rows)]),
             "tr_cold": pool(tr[(tr.StorageMinTempC == "2") & (tr.ShockG <= SHOCK_G)]), "tr_amb": pool(tr[(tr.StorageMinTempC == "15") & (tr.ShockG <= SHOCK_G)]),
             "tr_shock": pool(tr[tr.ShockG > SHOCK_G])}
        p_breach = {"cold": float(brk(zone_rows[zone_rows.StorageMinTempC == "2"]).mean()), "amb": float(brk(zone_rows[zone_rows.StorageMinTempC == "15"]).mean())}
        p_shock = float((tr.ShockG > SHOCK_G).mean())
        rows = []

        def add(r, **kw):
            self.ctr["iot"] += 1
            dev = kw["DeviceID"]; seq[dev] = seq.get(dev, 0) + 1
            row = dict(SensorReadingID=f"IOTR-{self.ctr['iot']:010d}", EventSequenceNumber=int(seq[dev]), **kw)
            t, h, sk = float(r.TemperatureC), float(r.RelativeHumidityPct), float(r.ShockG)
            tb, hb = (t < row["StorageMinTempC"] or t > row["StorageMaxTempC"]), h > row["MaxHumidityPct"]
            sb = sk > SHOCK_G
            dev_c = max(row["StorageMinTempC"] - t, t - row["StorageMaxTempC"], 0)
            row.update(TemperatureC=round(t, 2), RelativeHumidityPct=round(h, 2), ShockG=round(sk, 2), DoorOpenFlag=r.DoorOpenFlag, BatteryLevelPct=round(float(r.BatteryLevelPct), 1),
                       SignalStrengthDbm=int(float(r.SignalStrengthDbm)), TemperatureBreachFlag="Y" if tb else "N", HumidityBreachFlag="Y" if hb else "N",
                       ThresholdBreachFlag="Y" if (tb or hb or sb) else "N",
                       AlertSeverity=("Critical" if (dev_c >= 2 or sk >= 4) else "Warning") if (tb or hb or sb) else "Normal",
                       ReadingQuality=r.ReadingQuality, DataLatencySeconds=int(float(r.DataLatencySeconds)), LateArrivalFlag=r.LateArrivalFlag)
            ev = row.pop("_ev")
            row["EventTimestampUTC"] = ev.strftime("%Y-%m-%dT%H:%M:%SZ")
            row["IngestionTimestampUTC"] = (ev + timedelta(seconds=row["DataLatencySeconds"])).strftime("%Y-%m-%dT%H:%M:%SZ")
            rows.append(row)

        # warehouse zones: 3-hourly
        for z, zi in zinfo.iterrows():
            kind = "cold" if str(z).find("COLD") >= 0 else "amb"
            for day in self.days:
                for hr in range(0, 24, 3):
                    ev = datetime(day.year, day.month, day.day, hr)
                    src = P[f"wz_{kind}_b"] if rng.random() < p_breach[kind] else P[f"wz_{kind}"]
                    r = src.iloc[int(rng.integers(len(src)))]
                    add(r, DeviceID=zi.dev, DeviceType=const.DeviceType if False else "Warehouse environmental logger", AssetType="WarehouseZone", ShipmentID="", SSCC18="",
                        WarehouseID=zi.wh, StorageZoneID=z, _ev=ev, Latitude=round(zi.lat, 5), Longitude=round(zi.lon, 5),
                        StorageMinTempC=int(zi.mn), StorageMaxTempC=int(zi.mx), MaxHumidityPct=int(zi.hm), SourceStream="mqtt/pharma/warehouse/environment")
        # in-transit shipments overlapping the cycle (continuing in-flight shipments that already have a device, plus newly dispatched ones)
        dl = pd.concat([self.dlv, self.new_dlv], ignore_index=True).drop_duplicates("ShipmentID")
        dl["disp"] = pd.to_datetime(dl.DispatchDate); dl["hours"] = fnum(dl.TransitHours)
        dl["end"] = dl.disp.dt.normalize() + pd.to_timedelta(8, "h") + pd.to_timedelta(dl.hours, "h")
        have_dev = set(tr.ShipmentID)
        new_ids = set(self.new_dlv.ShipmentID)
        cs, ce = datetime(self.start.year, self.start.month, self.start.day), datetime(self.end.year, self.end.month, self.end.day, 23, 59, 59)
        origin = tr.sort_values("ts").groupby("ShipmentID").first().merge(self.dlv[["ShipmentID", "OriginPlantID", "DestinationWarehouseID"]].drop_duplicates("ShipmentID"), left_index=True, right_on="ShipmentID")
        o_xy = origin.groupby("OriginPlantID")[["Latitude", "Longitude"]].mean()
        d_xy = tr.sort_values("ts").groupby("ShipmentID").last().merge(self.dlv[["ShipmentID", "DestinationWarehouseID"]].drop_duplicates("ShipmentID"), left_index=True, right_on="ShipmentID").groupby("DestinationWarehouseID")[["Latitude", "Longitude"]].mean()
        last_ts = tr.groupby("ShipmentID").ts.max()
        incident_hours = None
        for _, s in dl.iterrows():
            sid = s.ShipmentID
            if sid not in new_ids and sid not in have_dev:
                continue
            t0 = s.disp.to_pydatetime().replace(hour=8, minute=0, second=0)
            if sid in last_ts.index:
                t0 = (last_ts[sid] + pd.Timedelta(minutes=30)).to_pydatetime()
            t1 = (t0 + timedelta(hours=0)) if False else s.end.to_pydatetime()
            first = max(t0, cs); last_ev = min(t1, ce)
            if first > last_ev:
                continue
            cold = s.ColdChainRequiredFlag == "Y"
            lo, hi = (2, 8) if cold else (15, 25)
            hum = 75 if cold else 65
            n = int((last_ev - first).total_seconds() // 1800) + 1
            dev = f"IOT-TRN-{int(sid[-7:]):07d}"
            xy0 = o_xy.loc[s.OriginPlantID].values if s.OriginPlantID in o_xy.index else np.array([39.0, -98.0])
            xy1 = d_xy.loc[s.DestinationWarehouseID].values if s.DestinationWarehouseID in d_xy.index else xy0
            total_n = int((t1 - t0).total_seconds() // 1800) + 1
            inc_at = set()
            if sid == self.incident_ship and self.inject:
                k0 = int(rng.integers(max(total_n // 4, 1), max(total_n // 2, 2))); inc_at = set(range(k0, k0 + 8))
                self.incident_manifest["reading_window"] = [(t0 + timedelta(minutes=30 * k0)).isoformat(), (t0 + timedelta(minutes=30 * (k0 + 7))).isoformat()]
            for k in range(n):
                ev = first + timedelta(minutes=30 * k)
                gk = int((ev - t0).total_seconds() // 1800)
                src = P["tr_shock"] if rng.random() < p_shock else P["tr_cold" if cold else "tr_amb"]
                r = src.iloc[int(rng.integers(len(src)))].astype(object).copy()
                if gk in inc_at:                                                  # SYNTHETIC cold-chain incident: sustained temperature rise above the ceiling
                    r["TemperatureC"] = hi + float(rng.uniform(2.5, 6.0)); r["ReadingQuality"] = "Valid"; r["ShockG"] = min(float(r.ShockG), 1.5)
                    r["RelativeHumidityPct"] = float(r.RelativeHumidityPct)
                f = min(1.0, gk / max(total_n - 1, 1))
                lat, lon = xy0[0] + (xy1[0] - xy0[0]) * f + rng.normal(0, 0.05), xy0[1] + (xy1[1] - xy0[1]) * f + rng.normal(0, 0.05)
                add(r, DeviceID=dev, DeviceType="Multi-sensor transport logger", AssetType="Shipment", ShipmentID=sid, SSCC18=s.SSCC18, WarehouseID="", StorageZoneID="",
                    _ev=ev, Latitude=round(lat, 5), Longitude=round(lon, 5), StorageMinTempC=lo, StorageMaxTempC=hi, MaxHumidityPct=hum, SourceStream="mqtt/pharma/transport/telemetry")
        df = pd.DataFrame(rows)
        # copy constants & enum values exactly from source rows
        df["DeviceType"] = np.where(df.AssetType == "WarehouseZone", zone_rows.DeviceType.iloc[0], tr.DeviceType.iloc[0])
        self.new_iot = df[raw_columns("iot")].sort_values("EventTimestampUTC").reset_index(drop=True)
        return self.new_iot

    # ------------------------------------------------------------------ orchestration
    def run(self, out_dir=None):
        out = Path(out_dir or settings.GENERATED_DIR / f"cycle_{self.cycle:02d}")
        out.mkdir(parents=True, exist_ok=True)
        self.gen_master()
        self.gen_manufacturing(); self.gen_delivery(); self.gen_warehouse(); self.gen_hospital(); self.gen_sales(); self.gen_iot()
        frames = {"manufacturing": self.new_mfg, "delivery": self.new_dlv, "warehouse": self.new_wh, "hospital": self.new_hosp, "sales": self.new_sales, "iot": self.new_iot}
        if getattr(self, "new_master", None) is not None:
            frames["master"] = self.new_master
        for d, df in frames.items():
            stem = Path(DICT[d]["file"]).stem
            df[raw_columns(d)].to_csv(out / f"{stem}_cycle{self.cycle:02d}.csv", index=False)
            self.manifest["rows"][d] = int(len(df))
        (out / "manifest.json").write_text(json.dumps(self.manifest, indent=1))
        return self.manifest


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--cycle", type=int, required=True)
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--no-scenarios", action="store_true")
    a = ap.parse_args()
    print(json.dumps(Gen(a.cycle, a.seed, not a.no_scenarios).run(), indent=1))
