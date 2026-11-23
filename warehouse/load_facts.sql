-- Fact loads. All use INSERT OR IGNORE on the business key => re-running a batch never duplicates rows.
INSERT OR IGNORE INTO dwh.fact_pharmacy_sales
SELECT s.SalesTransactionID, strftime(s.SalesDate,'%Y%m%d')::INTEGER, s.SalesTimestampUTC, m.medicine_key, ph.pharmacy_key, ch.channel_key, b.batch_key, l.lot_key,
  sp.profile_key, s.PharmacyOrderID, s.PharmacyDeliveryID, s.QuantitySoldPacks, s.UnitRetailPriceUSD, s.GrossSalesAmountUSD, s.DiscountAmountUSD,
  s.NetSalesAmountUSD, s.SalesTaxUSD, s.CostOfGoodsSoldUSD, s.GrossMarginUSD, s.ReturnedQuantityPacks, s.DaysToExpiryAtSale,
  -- ASSUMPTION A2: 'Returned to sender' e-commerce orders are not realised revenue; returned packs are netted proportionally
  CASE WHEN s.EcommerceDeliveryStatus = 'Returned to sender' THEN 0
       ELSE s.NetSalesAmountUSD - s.ReturnedQuantityPacks * s.NetSalesAmountUSD / s.QuantitySoldPacks END, s._batch_id
FROM etl.sales s
JOIN dwh.dim_medicine m ON m.medicine_id = s.MedicineID AND s.SalesDate >= m.valid_from AND s.SalesDate < coalesce(m.valid_to, DATE '9999-12-31')
JOIN dwh.dim_pharmacy ph ON ph.pharmacy_id = s.PharmacyID
JOIN dwh.dim_channel ch ON ch.channel_name = CASE WHEN s.SalesChannel = 'Ecommerce' THEN 'E-commerce' WHEN s.PharmacyType = 'Hospital Pharmacy' THEN 'Hospital Pharmacy'
                                                  WHEN s.PharmacyType = 'Chain Pharmacy' THEN 'Retail Chain' ELSE 'Retail Independent' END
JOIN dwh.dim_batch b ON b.production_batch_id = s.ProductionBatchID
JOIN dwh.dim_lot l ON l.warehouse_lot_id = s.WarehouseLotID
JOIN dwh.dim_sales_profile sp ON sp.profile_hash = md5(concat_ws('|', s.CustomerSegment, s.PayerType, s.PaymentMethod,
     CASE WHEN s.PromotionCode='None' THEN 'No promotion' ELSE s.PromotionCode END, s.PrescriptionRequiredFlag, s.EcommerceDeliveryStatus, s.ReturnFlag, s.SaleStatus));

-- Delivery attributes repeat on every sales line: take ONE row per PharmacyDeliveryID
INSERT OR IGNORE INTO dwh.fact_pharmacy_delivery
SELECT d.PharmacyDeliveryID, strftime(d.PharmacyDeliveryDate,'%Y%m%d')::INTEGER, ph.pharmacy_key, l.lot_key, b.batch_key, m.medicine_key, l.warehouse_key,
  d.PharmacyOrderID, d.DeliveryQuantityPacks, (d.DeliveryOTIFFlag = 'Y')::TINYINT, d._batch_id
FROM (SELECT DISTINCT ON (PharmacyDeliveryID) * FROM etl.sales ORDER BY PharmacyDeliveryID, SalesDate) d
JOIN dwh.dim_medicine m ON m.medicine_id = d.MedicineID AND d.PharmacyDeliveryDate >= m.valid_from AND d.PharmacyDeliveryDate < coalesce(m.valid_to, DATE '9999-12-31')
JOIN dwh.dim_pharmacy ph ON ph.pharmacy_id = d.PharmacyID
JOIN dwh.dim_batch b ON b.production_batch_id = d.ProductionBatchID
JOIN dwh.dim_lot l ON l.warehouse_lot_id = d.WarehouseLotID;

INSERT OR IGNORE INTO dwh.fact_hospital_demand
SELECT e.HospitalDemandRecordID, strftime(e.DemandMonth,'%Y%m%d')::INTEGER, h.hospital_key, m.medicine_key, ds.status_key,
  e.ForecastDemandPacks, e.RequestedQuantityPacks, e.ApprovedQuantityPacks, e.ReceivedQuantityPacks, e.EmergencyRequestQuantityPacks, e.OpeningStockPacks,
  e.DispensedQuantityPacks, e.ConsumedQuantityPacks, e.WastageQuantityPacks, e.ClosingStockPacks, e.UnfulfilledDemandPacks, e.StockoutDays, e.AverageLeadTimeDays,
  e.ServiceLevelPct, e.EstimatedDiseaseCases, e.DiseaseRelatedAdmissions, e.OutpatientEncounters, e.DemandTrendIndex, e._batch_id
FROM etl.hospital e
JOIN dwh.dim_hospital h ON h.hospital_id = e.HospitalID AND e.DemandMonth >= h.valid_from AND e.DemandMonth < coalesce(h.valid_to, DATE '9999-12-31')
JOIN dwh.dim_medicine m ON m.medicine_id = e.MedicineID AND e.DemandMonth >= m.valid_from AND e.DemandMonth < coalesce(m.valid_to, DATE '9999-12-31')
JOIN dwh.dim_demand_status ds ON ds.status_hash = md5(concat_ws('|', e.MedicationRequestStatus, e.FormularyStatus));

INSERT OR IGNORE INTO dwh.fact_manufacturing
SELECT e.ManufacturingOrderID, b.batch_key, m.medicine_key, pl.plant_key, c.context_key,
  strftime(e.OrderDate,'%Y%m%d')::INTEGER, strftime(e.PlannedStartDate,'%Y%m%d')::INTEGER, strftime(e.PlannedCompletionDate,'%Y%m%d')::INTEGER,
  strftime(e.ActualStartDate,'%Y%m%d')::INTEGER, strftime(e.ActualCompletionDate,'%Y%m%d')::INTEGER, strftime(e.QualitySampleDate,'%Y%m%d')::INTEGER,
  strftime(e.BatchReleaseDate,'%Y%m%d')::INTEGER, strftime(e.ExpiryDate,'%Y%m%d')::INTEGER,
  e.PlannedQuantityPacks, e.ActualQuantityPacks, e.RejectedQuantityPacks, e.ReleasedQuantityPacks,
  round(100.0 * e.ReleasedQuantityPacks / NULLIF(e.ActualQuantityPacks, 0), 2),             -- recomputed (source matches)
  e.SetupHours, e.RunHours, e.DowntimeHours, e.DelayDays, CASE WHEN e.DelayReason = 'None' THEN 'No delay' ELSE e.DelayReason END,
  e.LaborCostUSD, e.MaterialCostUSD, e.OverheadCostUSD, e.TotalManufacturingCostUSD, e.DeviationFlag,
  CASE WHEN e.DeviationCategory = 'None' THEN 'No deviation' ELSE e.DeviationCategory END,
  date_diff('day', e.OrderDate, e.BatchReleaseDate), date_diff('day', e.PlannedCompletionDate, e.ActualCompletionDate), e._batch_id
FROM etl.manufacturing e
JOIN dwh.dim_batch b ON b.production_batch_id = e.ProductionBatchID
JOIN dwh.dim_medicine m ON m.medicine_id = e.MedicineID AND e.OrderDate >= m.valid_from AND e.OrderDate < coalesce(m.valid_to, DATE '9999-12-31')
JOIN dwh.dim_plant pl ON pl.plant_id = e.PlantID
JOIN dwh.dim_mfg_context c ON c.context_hash = md5(concat_ws('|', e.DemandSignalSource, e.PlanningRunType, e.ManufacturingPriority));

INSERT OR IGNORE INTO dwh.fact_manufacturer_delivery
SELECT e.ShipmentID || '-' || e.ShipmentLineNumber, s.shipment_key, b.batch_key, m.medicine_key, pl.plant_key, w.warehouse_key, c.carrier_key, o.outcome_key,
  strftime(e.DispatchDate,'%Y%m%d')::INTEGER, strftime(e.PromisedDeliveryDate,'%Y%m%d')::INTEGER, strftime(e.ActualDeliveryDate,'%Y%m%d')::INTEGER, e.ShipmentLineNumber,
  e.ShippedQuantityPacks, e.ReceivedQuantityPacks, e.DamagedQuantityPacks, e.ShortQuantityPacks, e.FreightCostUSD,
  e.FreightCostUSD / NULLIF(e.ShippedQuantityPacks, 0), date_diff('day', e.PromisedDeliveryDate, e.ActualDeliveryDate), e._batch_id
FROM etl.delivery e
JOIN dwh.dim_shipment s ON s.shipment_id = e.ShipmentID
JOIN dwh.dim_batch b ON b.production_batch_id = e.ProductionBatchID
JOIN dwh.dim_medicine m ON m.medicine_id = e.MedicineID AND e.DispatchDate >= m.valid_from AND e.DispatchDate < coalesce(m.valid_to, DATE '9999-12-31')
JOIN dwh.dim_plant pl ON pl.plant_id = e.OriginPlantID JOIN dwh.dim_warehouse w ON w.warehouse_id = e.DestinationWarehouseID
JOIN dwh.dim_carrier c ON c.carrier_id = e.CarrierID
JOIN dwh.dim_delivery_outcome o ON o.outcome_hash = md5(concat_ws('|', e.OnTimeDeliveryFlag, e.InFullDeliveryFlag, e.OTIFFlag,
     CASE WHEN e.DeliveryExceptionReason='None' THEN 'No exception' ELSE e.DeliveryExceptionReason END));

INSERT OR IGNORE INTO dwh.fact_inventory_snapshot
SELECT e.InventorySnapshotID, strftime(e.SnapshotDate,'%Y%m%d')::INTEGER, e.SnapshotDate, l.lot_key, l.batch_key, l.medicine_key, l.warehouse_key, l.zone_key, f.flags_key,
  e.OpeningQuantityPacks, e.ReceivedQuantityPacks, e.PutawayQuantityPacks, e.QuarantineQuantityPacks, e.AvailableQuantityPacks, e.ReservedQuantityPacks,
  e.PickedQuantityPacks, e.ShippedQuantityPacks, e.TransferInQuantityPacks, e.TransferOutQuantityPacks, e.DamagedQuantityPacks, e.ExpiredQuantityPacks,
  e.AdjustmentQuantityPacks, e.ClosingQuantityPacks, e.CycleCountVariancePacks, e.DockToStockHours, e.OrderPickingAccuracyPct, e.AllocatedBinCapacityPacks,
  date_diff('day', e.SnapshotDate, e.BatchExpiryDate),
  e.ClosingQuantityPacks * coalesce(b.cost_per_pack_usd, m.unit_cost_usd),           -- valuation at batch actual cost (fallback: master standard cost)
  e.ClosingQuantityPacks * m.wholesale_price_usd, e._batch_id
FROM etl.warehouse e
JOIN dwh.dim_lot l ON l.warehouse_lot_id = e.WarehouseLotID
JOIN dwh.dim_batch b ON b.batch_key = l.batch_key
JOIN dwh.dim_medicine m ON m.medicine_id = e.MedicineID AND e.SnapshotDate >= m.valid_from AND e.SnapshotDate < coalesce(m.valid_to, DATE '9999-12-31')
JOIN dwh.dim_inventory_flags f ON f.flags_hash = md5(concat_ws('|', e.InventoryStatus, e.StockoutFlag, e.NearExpiryFlag, e.FEFOComplianceFlag, e.CycleCountPerformedFlag, e.WarehouseActivityStatus));

INSERT OR IGNORE INTO dwh.fact_iot_reading
WITH x AS (
  SELECT i.*, dv.device_key, coalesce(z.zone_key, -1) AS zone_key, coalesce(sh.shipment_key, -1) AS shipment_key, coalesce(w.warehouse_key, -1) AS warehouse_key,
         st.status_key, coalesce(z.temp_min_c, sh.thr_temp_min_c) AS tmin, coalesce(z.temp_max_c, sh.thr_temp_max_c) AS tmax,
         coalesce(z.humidity_max_pct, sh.thr_humidity_max_pct) AS hmax
  FROM etl.iot i
  JOIN dwh.dim_device dv ON dv.device_id = i.DeviceID
  LEFT JOIN dwh.dim_storage_zone z ON z.storage_zone_id = i.StorageZoneID
  LEFT JOIN dwh.dim_shipment sh ON sh.shipment_id = i.ShipmentID
  LEFT JOIN dwh.dim_warehouse w ON w.warehouse_id = i.WarehouseID
  JOIN dwh.dim_reading_status st ON st.status_hash = md5(concat_ws('|', i.AlertSeverity, i.ReadingQuality, i.LateArrivalFlag, i.DoorOpenFlag,
       i.TemperatureBreachFlag, i.HumidityBreachFlag, i.ThresholdBreachFlag)))
SELECT SensorReadingID, EventTimestampUTC, strftime(EventTimestampUTC,'%Y%m%d')::INTEGER, hour(EventTimestampUTC)::TINYINT, device_key, zone_key, shipment_key,
  warehouse_key, status_key, TemperatureC, RelativeHumidityPct, Latitude, Longitude, ShockG, BatteryLevelPct, DataLatencySeconds, IngestionTimestampUTC,
  tmin::INTEGER, tmax::INTEGER, hmax::INTEGER,
  (TemperatureC < tmin OR TemperatureC > tmax), (RelativeHumidityPct > hmax), (ShockG > ${shock_g}),
  (TemperatureC < tmin OR TemperatureC > tmax OR RelativeHumidityPct > hmax OR ShockG > ${shock_g}),
  -- a breach only counts as CONFIRMED when the sensor reading is not flagged Suspect
  (TemperatureC < tmin OR TemperatureC > tmax OR RelativeHumidityPct > hmax OR ShockG > ${shock_g}) AND ReadingQuality = 'Valid',
  greatest(tmin - TemperatureC, TemperatureC - tmax, 0), _batch_id
FROM x;
