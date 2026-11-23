-- Dimension loads. Executed statement-by-statement by transformations/build_warehouse.py
CREATE OR REPLACE TABLE dwh.dim_date AS
SELECT strftime(d,'%Y%m%d')::INTEGER AS date_key, d::DATE AS full_date, year(d) AS year, quarter(d) AS quarter, month(d) AS month,
       monthname(d) AS month_name, strftime(d,'%Y-%m') AS year_month, weekofyear(d) AS week_of_year, dayofweek(d) AS day_of_week,
       dayname(d) AS day_name, dayofweek(d) IN (0,6) AS is_weekend, date_trunc('month',d)::DATE AS month_start, last_day(d)::DATE AS month_end
FROM generate_series(
    DATE '2022-01-01',
    GREATEST(
        DATE '2028-12-31',
        COALESCE(
            (
                SELECT MAX(expiry_date)
                FROM (
                    SELECT TRY_STRPTIME(
                        CAST(expiry_date_key AS VARCHAR),
                        '%Y%m%d'
                    )::DATE AS expiry_date
                    FROM dwh.fact_manufacturing

                    UNION ALL

                    SELECT ExpiryDate AS expiry_date
                    FROM etl.manufacturing
                ) dates
            ),
            DATE '2028-12-31'
        ) + INTERVAL 1 YEAR
    ),
    INTERVAL 1 DAY
) t(d);

INSERT OR IGNORE INTO dwh.dim_channel VALUES (1,'Hospital Pharmacy','Hospital'),(2,'Retail Chain','Retail'),(3,'Retail Independent','Retail'),(4,'E-commerce','E-commerce');
INSERT OR IGNORE INTO dwh.dim_warehouse VALUES (-1,'UNKNOWN','Not applicable',NULL,NULL,NULL,NULL);
INSERT OR IGNORE INTO dwh.dim_storage_zone VALUES (-1,'UNKNOWN',-1,'N/A',NULL,NULL,NULL,NULL,NULL,false,false);
INSERT OR IGNORE INTO dwh.dim_shipment(shipment_key, shipment_id) VALUES (-1,'UNKNOWN');
INSERT OR IGNORE INTO dwh.dim_hospital(hospital_key,hospital_id,hospital_name,valid_from,is_current) VALUES (-1,'UNKNOWN','Not applicable',DATE '1900-01-01',true);

-- ---- dim_medicine : SCD Type 2 ----
CREATE OR REPLACE TEMP TABLE inc_med AS
SELECT * FROM (SELECT m.*, md5(concat_ws('|', coalesce(GenericName,'~'), coalesce(FictionalBrandName,'~'), coalesce(DosageForm,'~'), coalesce(Strength,'~'),
   ColdChainFlag, StorageMinTempC, StorageMaxTempC, MaxHumidityPct, ShelfLifeMonths, MinimumRemainingShelfLifeDays, ManufacturingLeadTimeDays,
   StandardBatchSizePacks, SafetyStockDays, UnitManufacturingCostUSD, WholesalePriceUSD, RecommendedRetailPriceUSD, ProductStatus,
   coalesce(PrimarySupplierID,'~'), coalesce(PrimaryPlantID,'~'))) AS row_hash FROM etl.master m)
QUALIFY row_number() OVER (PARTITION BY MedicineID ORDER BY EffectiveFromDate DESC) = 1;

UPDATE dwh.dim_medicine d SET valid_to = i.EffectiveFromDate, is_current = false
FROM inc_med i WHERE d.medicine_id = i.MedicineID AND d.is_current AND d.row_hash <> i.row_hash;

INSERT INTO dwh.dim_medicine
SELECT nextval('dwh.seq_medicine'), i.MedicineID, i.InternalSKU, i.GTIN14, i.GenericName, i.FictionalBrandName, i.DiseaseCategory, i.ICD10Category,
  i.ATCCode, i.TherapeuticClass, i.DosageForm, i.Strength, i.RouteOfAdministration, i.PackSize, i.BaseUnitOfMeasure, i.PrescriptionClass,
  i.ControlledMedicineFlag, i.ColdChainFlag, i.StorageMinTempC || '-' || i.StorageMaxTempC || 'C', i.StorageMinTempC, i.StorageMaxTempC, i.MaxHumidityPct,
  i.ShelfLifeMonths, i.MinimumRemainingShelfLifeDays, i.PrimarySupplierID, i.PrimaryPlantID, i.ManufacturingLeadTimeDays, i.StandardBatchSizePacks,
  i.SafetyStockDays, i.UnitManufacturingCostUSD, i.WholesalePriceUSD, i.RecommendedRetailPriceUSD, i.ProductStatus, i.EffectiveFromDate,
  CASE WHEN EXISTS (SELECT 1 FROM dwh.dim_medicine x WHERE x.medicine_id = i.MedicineID) THEN i.EffectiveFromDate ELSE DATE '1900-01-01' END,
  NULL, true, i.row_hash
FROM inc_med i
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_medicine x WHERE x.medicine_id = i.MedicineID AND x.is_current AND x.row_hash = i.row_hash);

-- ---- dim_hospital : SCD Type 2 (attributes taken from monthly demand rows) ----
CREATE OR REPLACE TEMP TABLE hosp_new AS
WITH inc AS (SELECT HospitalID, HospitalName, HospitalGLN, HospitalType, HospitalPharmacyID, City, State, LicensedBeds, ICUBeds,
   AverageOccupancyRatePct, CASE WHEN TraumaLevel='None' THEN 'Not a trauma centre' ELSE TraumaLevel END AS TraumaLevel, CatchmentPopulation, DemandMonth,
   md5(concat_ws('|', HospitalName, HospitalGLN, HospitalType, HospitalPharmacyID, City, State, LicensedBeds, ICUBeds, AverageOccupancyRatePct, TraumaLevel, CatchmentPopulation)) AS row_hash
   FROM etl.hospital)
   , g AS (SELECT HospitalID, HospitalName, HospitalGLN, HospitalType, HospitalPharmacyID, City, State, LicensedBeds, ICUBeds, AverageOccupancyRatePct, TraumaLevel,
   CatchmentPopulation, row_hash, min(DemandMonth) AS first_month, max(DemandMonth) AS last_month FROM inc GROUP BY ALL)
SELECT * FROM g QUALIFY row_number() OVER (PARTITION BY HospitalID ORDER BY last_month DESC) = 1;

UPDATE dwh.dim_hospital d SET valid_to = n.first_month, is_current = false
FROM hosp_new n WHERE d.hospital_id = n.HospitalID AND d.is_current AND d.row_hash <> n.row_hash;

INSERT INTO dwh.dim_hospital
SELECT nextval('dwh.seq_hospital'), n.HospitalID, n.HospitalName, n.HospitalGLN, n.HospitalType, n.HospitalPharmacyID, n.City, n.State, sw.serving_warehouse_id,
  n.LicensedBeds, n.ICUBeds, n.AverageOccupancyRatePct, n.TraumaLevel, n.CatchmentPopulation,
  CASE WHEN EXISTS (SELECT 1 FROM dwh.dim_hospital x WHERE x.hospital_id = n.HospitalID) THEN n.first_month ELSE DATE '1900-01-01' END,
  NULL, true, n.row_hash
FROM hosp_new n LEFT JOIN ref.state_warehouse sw ON sw.state = n.State
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_hospital x WHERE x.hospital_id = n.HospitalID AND x.is_current AND x.row_hash = n.row_hash);

-- ---- simple Type-1 dimensions ----
INSERT INTO dwh.dim_plant
SELECT nextval('dwh.seq_plant'), p.id, p.name, p.gln FROM (SELECT DISTINCT OriginPlantID id, OriginPlantName name, OriginPlantGLN gln FROM etl.delivery) p
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_plant x WHERE x.plant_id = p.id);
INSERT INTO dwh.dim_plant
SELECT nextval('dwh.seq_plant'), p.id, 'Unknown plant ' || p.id, NULL FROM (SELECT DISTINCT PlantID id FROM etl.manufacturing) p
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_plant x WHERE x.plant_id = p.id);

INSERT INTO dwh.dim_warehouse
SELECT nextval('dwh.seq_warehouse'), w.id, w.name, w.gln, w.city, w.state, NULL FROM
 (SELECT DISTINCT DestinationWarehouseID id, DestinationWarehouseName name, DestinationWarehouseGLN gln, DestinationCity city, DestinationState state FROM etl.delivery) w
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_warehouse x WHERE x.warehouse_id = w.id);
INSERT INTO dwh.dim_warehouse
SELECT nextval('dwh.seq_warehouse'), w.id, 'Unknown warehouse ' || w.id, NULL, NULL, NULL, NULL FROM (SELECT DISTINCT WarehouseID id FROM etl.warehouse) w
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_warehouse x WHERE x.warehouse_id = w.id);
UPDATE dwh.dim_warehouse d SET total_capacity_packs = c.cap
FROM (SELECT WarehouseID, arg_max(WarehouseTotalCapacityPacks, SnapshotDate) cap FROM etl.warehouse GROUP BY 1) c WHERE d.warehouse_id = c.WarehouseID;

INSERT INTO dwh.dim_storage_zone
SELECT nextval('dwh.seq_zone'), z.zone, w.warehouse_key, CASE WHEN z.zone LIKE '%-COLD-%' THEN 'COLD' ELSE 'AMBIENT' END,
  coalesce(z.mn, CASE WHEN z.zone LIKE '%-COLD-%' THEN 2 ELSE 15 END), coalesce(z.mx, CASE WHEN z.zone LIKE '%-COLD-%' THEN 8 ELSE 25 END),
  coalesce(z.hm, CASE WHEN z.zone LIKE '%-COLD-%' THEN 75 ELSE 65 END), z.lat, z.lon, z.in_wms, z.in_iot
FROM (SELECT coalesce(a.z, b.z) zone, coalesce(a.wh, b.wh) wh, b.mn, b.mx, b.hm, b.lat, b.lon, a.z IS NOT NULL in_wms, b.z IS NOT NULL in_iot
      FROM (SELECT DISTINCT StorageZoneID z, WarehouseID wh FROM etl.warehouse) a
      FULL JOIN (SELECT StorageZoneID z, any_value(WarehouseID) wh, min(StorageMinTempC) mn, max(StorageMaxTempC) mx, max(MaxHumidityPct) hm,
                        avg(Latitude) lat, avg(Longitude) lon FROM etl.iot WHERE StorageZoneID IS NOT NULL GROUP BY 1) b ON a.z = b.z) z
JOIN dwh.dim_warehouse w ON w.warehouse_id = z.wh
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_storage_zone x WHERE x.storage_zone_id = z.zone);
UPDATE dwh.dim_storage_zone d SET in_iot = true, latitude = coalesce(d.latitude, b.lat), longitude = coalesce(d.longitude, b.lon)
FROM (SELECT StorageZoneID z, avg(Latitude) lat, avg(Longitude) lon FROM etl.iot WHERE StorageZoneID IS NOT NULL GROUP BY 1) b WHERE d.storage_zone_id = b.z;
UPDATE dwh.dim_storage_zone d SET in_wms = true FROM (SELECT DISTINCT StorageZoneID z FROM etl.warehouse) a WHERE d.storage_zone_id = a.z;

INSERT INTO dwh.dim_carrier
SELECT nextval('dwh.seq_carrier'), c.id, c.name, c.mode FROM (SELECT DISTINCT CarrierID id, CarrierName name, TransportMode mode FROM etl.delivery) c
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_carrier x WHERE x.carrier_id = c.id);

INSERT INTO dwh.dim_pharmacy
SELECT nextval('dwh.seq_pharmacy'), p.PharmacyID, p.PharmacyName, g.PharmacyGLN, p.PharmacyType, p.PharmacyCity, p.PharmacyState, p.HospitalID,
  (SELECT h.hospital_key FROM dwh.dim_hospital h WHERE h.hospital_id = p.HospitalID AND h.is_current)
FROM (SELECT DISTINCT ON (PharmacyID) PharmacyID, PharmacyName, PharmacyType, PharmacyCity, PharmacyState, HospitalID FROM etl.sales ORDER BY PharmacyID, SalesDate DESC) p
LEFT JOIN ref.pharmacy_gln g ON g.PharmacyID = p.PharmacyID
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_pharmacy x WHERE x.pharmacy_id = p.PharmacyID);

INSERT INTO dwh.dim_batch
SELECT nextval('dwh.seq_batch'), e.ProductionBatchID, e.ManufacturingOrderID, m.medicine_key, pl.plant_key, e.BatchReleaseDate, e.ExpiryDate, e.BatchStatus,
  e.QualityTestStatus, coalesce(e.CostPerReleasedPackUSD, e.TotalManufacturingCostUSD / NULLIF(e.ReleasedQuantityPacks, 0))
FROM etl.manufacturing e
JOIN dwh.dim_medicine m ON m.medicine_id = e.MedicineID AND e.OrderDate >= m.valid_from AND e.OrderDate < coalesce(m.valid_to, DATE '9999-12-31')
JOIN dwh.dim_plant pl ON pl.plant_id = e.PlantID
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_batch x WHERE x.production_batch_id = e.ProductionBatchID);

INSERT INTO dwh.dim_lot
SELECT nextval('dwh.seq_lot'), l.lot, b.batch_key, b.medicine_key, w.warehouse_key, z.zone_key, l.ship, l.line, l.exp, l.first_date
FROM (SELECT WarehouseLotID lot, any_value(ProductionBatchID) batch, any_value(WarehouseID) wh, any_value(StorageZoneID) zone, any_value(InboundShipmentID) ship,
             any_value(InboundShipmentLineNumber) line, any_value(BatchExpiryDate) exp, min(SnapshotDate) first_date FROM etl.warehouse GROUP BY 1) l
JOIN dwh.dim_batch b ON b.production_batch_id = l.batch
JOIN dwh.dim_warehouse w ON w.warehouse_id = l.wh
JOIN dwh.dim_storage_zone z ON z.storage_zone_id = l.zone
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_lot x WHERE x.warehouse_lot_id = l.lot);

INSERT INTO dwh.dim_shipment
SELECT nextval('dwh.seq_shipment'), s.sid, s.sscc, c.carrier_key, pl.plant_key, w.warehouse_key, c.transport_mode, s.cold, s.mon, s.exc, s.dist, s.transit, s.seal,
  s.dispatch, s.promised, s.actual, s.tmin, s.tmax, s.hmax, s.lines
FROM (SELECT e.ShipmentID sid, any_value(e.SSCC18) sscc, any_value(e.CarrierID) car, any_value(e.OriginPlantID) plant, any_value(e.DestinationWarehouseID) wh,
        any_value(e.ColdChainRequiredFlag) cold, any_value(e.TemperatureMonitoringRequiredFlag) mon, any_value(e.TemperatureExcursionFlag) exc,
        any_value(e.DistanceMiles) dist, any_value(e.TransitHours) transit, any_value(e.SealNumber) seal, min(e.DispatchDate) dispatch,
        any_value(e.PromisedDeliveryDate) promised, any_value(e.ActualDeliveryDate) actual,
        max(m.temp_min_c) tmin, min(m.temp_max_c) tmax, min(m.humidity_max_pct) hmax, count(*) lines
      FROM etl.delivery e JOIN dwh.dim_medicine m ON m.medicine_id = e.MedicineID AND e.DispatchDate >= m.valid_from AND e.DispatchDate < coalesce(m.valid_to, DATE '9999-12-31')
      GROUP BY 1) s
JOIN dwh.dim_carrier c ON c.carrier_id = s.car JOIN dwh.dim_plant pl ON pl.plant_id = s.plant JOIN dwh.dim_warehouse w ON w.warehouse_id = s.wh
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_shipment x WHERE x.shipment_id = s.sid);

INSERT INTO dwh.dim_device
SELECT nextval('dwh.seq_device'), d.id, d.t, d.a FROM (SELECT DeviceID id, any_value(DeviceType) t, any_value(AssetType) a FROM etl.iot GROUP BY 1) d
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_device x WHERE x.device_id = d.id);

-- ---- junk dimensions (distinct flag combinations) ----
INSERT INTO dwh.dim_sales_profile
SELECT nextval('dwh.seq_junk'), s.h, s.a, s.b, s.c, s.d, s.e, s.f, s.g, s.i FROM (SELECT DISTINCT
  md5(concat_ws('|', CustomerSegment, PayerType, PaymentMethod, CASE WHEN PromotionCode='None' THEN 'No promotion' ELSE PromotionCode END, PrescriptionRequiredFlag, EcommerceDeliveryStatus, ReturnFlag, SaleStatus)) h,
  CustomerSegment a, PayerType b, PaymentMethod c, CASE WHEN PromotionCode='None' THEN 'No promotion' ELSE PromotionCode END d, PrescriptionRequiredFlag e, EcommerceDeliveryStatus f, ReturnFlag g, SaleStatus i
  FROM etl.sales) s WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_sales_profile x WHERE x.profile_hash = s.h);

INSERT INTO dwh.dim_inventory_flags
SELECT nextval('dwh.seq_junk'), s.h, s.a, s.b, s.c, s.d, s.e, s.f FROM (SELECT DISTINCT
  md5(concat_ws('|', InventoryStatus, StockoutFlag, NearExpiryFlag, FEFOComplianceFlag, CycleCountPerformedFlag, WarehouseActivityStatus)) h,
  InventoryStatus a, StockoutFlag b, NearExpiryFlag c, FEFOComplianceFlag d, CycleCountPerformedFlag e, WarehouseActivityStatus f FROM etl.warehouse) s
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_inventory_flags x WHERE x.flags_hash = s.h);

INSERT INTO dwh.dim_delivery_outcome
SELECT nextval('dwh.seq_junk'), s.h, s.a, s.b, s.c, s.d FROM (SELECT DISTINCT
  md5(concat_ws('|', OnTimeDeliveryFlag, InFullDeliveryFlag, OTIFFlag, CASE WHEN DeliveryExceptionReason='None' THEN 'No exception' ELSE DeliveryExceptionReason END)) h,
  OnTimeDeliveryFlag a, InFullDeliveryFlag b, OTIFFlag c, CASE WHEN DeliveryExceptionReason='None' THEN 'No exception' ELSE DeliveryExceptionReason END d FROM etl.delivery) s
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_delivery_outcome x WHERE x.outcome_hash = s.h);

INSERT INTO dwh.dim_reading_status
SELECT nextval('dwh.seq_junk'), s.h, s.a, s.b, s.c, s.d, s.e, s.f, s.g FROM (SELECT DISTINCT
  md5(concat_ws('|', AlertSeverity, ReadingQuality, LateArrivalFlag, DoorOpenFlag, TemperatureBreachFlag, HumidityBreachFlag, ThresholdBreachFlag)) h,
  AlertSeverity a, ReadingQuality b, LateArrivalFlag c, DoorOpenFlag d, TemperatureBreachFlag e, HumidityBreachFlag f, ThresholdBreachFlag g FROM etl.iot) s
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_reading_status x WHERE x.status_hash = s.h);

INSERT INTO dwh.dim_mfg_context
SELECT nextval('dwh.seq_junk'), s.h, s.a, s.b, s.c FROM (SELECT DISTINCT md5(concat_ws('|', DemandSignalSource, PlanningRunType, ManufacturingPriority)) h,
  DemandSignalSource a, PlanningRunType b, ManufacturingPriority c FROM etl.manufacturing) s
WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_mfg_context x WHERE x.context_hash = s.h);

INSERT INTO dwh.dim_demand_status
SELECT nextval('dwh.seq_junk'), s.h, s.a, s.b FROM (SELECT DISTINCT md5(concat_ws('|', MedicationRequestStatus, FormularyStatus)) h,
  MedicationRequestStatus a, FormularyStatus b FROM etl.hospital) s WHERE NOT EXISTS (SELECT 1 FROM dwh.dim_demand_status x WHERE x.status_hash = s.h);
