"""Reconciliation of the built DuckDB warehouse against the ORIGINAL source CSVs + structural integrity."""
import pandas as pd
import duckdb
import pytest
from config import settings

pytestmark = [pytest.mark.dwh, pytest.mark.skipif(not settings.DUCKDB_PATH.exists(), reason="warehouse not built")]


@pytest.fixture(scope="module")
def con():
    c = duckdb.connect(str(settings.DUCKDB_PATH), read_only=True); yield c; c.close()


def test_source_totals_are_preserved(con, raw_dir):
    """Base rows are a subset of the warehouse: filter facts to the original date range and compare to the CSV to the cent."""
    s = pd.read_csv(raw_dir / "05_pharmacy_sales_data.csv", usecols=["NetSalesAmountUSD", "QuantitySoldPacks"])
    r = con.execute("SELECT count(*), sum(net_sales_usd), sum(qty_sold_packs) FROM dwh.fact_pharmacy_sales WHERE sales_date_key <= 20251231").fetchone()
    assert r[0] == len(s) and abs(r[1] - s.NetSalesAmountUSD.sum()) < 0.5 and r[2] == s.QuantitySoldPacks.sum()
    h = pd.read_csv(raw_dir / "06_hospital_demand_data.csv", usecols=["ConsumedQuantityPacks", "UnfulfilledDemandPacks"])
    r = con.execute("SELECT count(*), sum(consumed_qty_packs), sum(unfulfilled_demand_packs) FROM dwh.fact_hospital_demand WHERE month_date_key <= 20251201").fetchone()
    assert r == (len(h), h.ConsumedQuantityPacks.sum(), h.UnfulfilledDemandPacks.sum())


def test_pharmacy_delivery_not_inflated(con, raw_dir):
    s = pd.read_csv(raw_dir / "05_pharmacy_sales_data.csv", usecols=["PharmacyDeliveryID", "DeliveryQuantityPacks"])
    truth = s.drop_duplicates("PharmacyDeliveryID").DeliveryQuantityPacks.sum()
    got = con.execute("SELECT sum(delivery_qty_packs) FROM dwh.fact_pharmacy_delivery WHERE date_key <= 20251231").fetchone()[0]
    assert got <= truth * 1.0001 and got < s.DeliveryQuantityPacks.sum() / 50       # nowhere near the 132x naive sum


@pytest.mark.parametrize("fact,fk,dim,dk", [
    ("fact_pharmacy_sales", "medicine_key", "dim_medicine", "medicine_key"), ("fact_pharmacy_sales", "lot_key", "dim_lot", "lot_key"),
    ("fact_pharmacy_sales", "pharmacy_key", "dim_pharmacy", "pharmacy_key"), ("fact_inventory_snapshot", "lot_key", "dim_lot", "lot_key"),
    ("fact_iot_reading", "device_key", "dim_device", "device_key"), ("fact_iot_reading", "zone_key", "dim_storage_zone", "zone_key"),
    ("fact_manufacturer_delivery", "shipment_key", "dim_shipment", "shipment_key"), ("fact_hospital_demand", "hospital_key", "dim_hospital", "hospital_key"),
    ("fact_manufacturing", "batch_key", "dim_batch", "batch_key")])
def test_no_orphan_foreign_keys(con, fact, fk, dim, dk):
    n = con.execute(f"SELECT count(*) FROM dwh.{fact} f LEFT JOIN dwh.{dim} d ON d.{dk} = f.{fk} WHERE d.{dk} IS NULL").fetchone()[0]
    assert n == 0


def test_scd2_has_exactly_one_current_version_and_no_overlap(con):
    assert con.execute("SELECT count(*) FROM (SELECT medicine_id FROM dwh.dim_medicine WHERE is_current GROUP BY 1 HAVING count(*) > 1)").fetchone()[0] == 0
    assert con.execute("""SELECT count(*) FROM dwh.dim_medicine a JOIN dwh.dim_medicine b ON a.medicine_id=b.medicine_id AND a.medicine_key<b.medicine_key
                          AND a.valid_from < coalesce(b.valid_to, DATE '9999-12-31') AND b.valid_from < coalesce(a.valid_to, DATE '9999-12-31')""").fetchone()[0] == 0


def test_iot_recomputed_flags_match_source_reported(con):
    bad = con.execute("""SELECT count(*) FROM dwh.fact_iot_reading f JOIN dwh.dim_reading_status r USING(status_key)
                         WHERE (r.temp_breach_reported='Y') <> f.temp_breach_calc OR (r.threshold_breach_reported='Y') <> f.breach_calc""").fetchone()[0]
    assert bad == 0


def test_excursion_episodes_cover_all_confirmed_readings(con):
    assert con.execute("SELECT sum(readings) FROM mart.fact_excursion").fetchone()[0] == con.execute("SELECT count(*) FROM dwh.fact_iot_reading WHERE confirmed_breach").fetchone()[0]


def test_enterprise_drill_across_does_not_multiply_rows(con):
    pairs = [("sales_units", "SELECT sum(qty_sold_packs) FROM dwh.fact_pharmacy_sales"), ("hospital_consumed_packs", "SELECT sum(consumed_qty_packs) FROM dwh.fact_hospital_demand"),
             ("wh_outbound_packs", "SELECT sum(shipped_qty_packs) FROM dwh.fact_inventory_snapshot"), ("wh_received_packs", "SELECT sum(received_qty_packs) FROM dwh.fact_inventory_snapshot")]
    for col, truth in pairs:
        assert con.execute(f"SELECT sum({col}) FROM mart.enterprise_supply_demand").fetchone()[0] == con.execute(truth).fetchone()[0], col


def test_shipment_otif_is_not_line_otif(con):
    line = con.execute("SELECT avg((o.otif_flag='Y')::INT) FROM dwh.fact_manufacturer_delivery f JOIN dwh.dim_delivery_outcome o USING(outcome_key)").fetchone()[0]
    shp = con.execute("SELECT avg(otif::INT) FROM mart.shipment_cold_chain").fetchone()[0]
    assert shp <= line + 1e-9


def test_inventory_closing_value_matches_quantity_times_cost(con):
    bad = con.execute("""SELECT count(*) FROM dwh.fact_inventory_snapshot f JOIN dwh.dim_batch b USING(batch_key) JOIN dwh.dim_medicine m ON m.medicine_key=f.medicine_key
                         WHERE abs(f.closing_value_cost_usd - f.closing_qty_packs * coalesce(b.cost_per_pack_usd, m.unit_cost_usd)) > 0.01""").fetchone()[0]
    assert bad == 0
