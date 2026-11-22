"""Single source of truth for every source column.

Line format:  Column|type|decision|target|reason
  type     : T text, I int, F float, D ISO date, DM M/D/YYYY date, TS ISO-8601 UTC timestamp
  decision : K keep in DWH            (category 1)
             X keep after transform   (category 2)
             R raw/staging only       (category 3)
             E exclude from analytics (category 4)  -> stays in raw only
             Q investigate / keep as 'source-reported' (category 5)
Only K, X and Q columns are persisted in stg.<domain> and forwarded to the DWH.
R and E columns are preserved in raw.<domain> (and still used by DQ cross-checks).
"""
DICT = {}

DICT["master"] = dict(file="01_master_data.csv", bk=["MedicineID","EffectiveFromDate"], spec="""
MedicineID|T|K|dim_medicine.medicine_id|Business key; joins every fact table
InternalSKU|T|K|dim_medicine.internal_sku|ERP alternate key; needed to trace back to source system
GTIN14|T|X|dim_medicine.gtin14|GS1 product id; loaded as TEXT (CSV import drops the leading zero)
GenericName|T|K|dim_medicine.generic_name|Primary product label on every dashboard
FictionalBrandName|T|K|dim_medicine.brand_name|Display label / brand analysis
DiseaseCategory|T|K|dim_medicine.disease_category|Top level of therapeutic hierarchy; links to hospital disease demand
ICD10Category|T|K|dim_medicine.icd10_category|Standard clinical grouping used by hospital demand
ATCCode|T|K|dim_medicine.atc_code|WHO ATC code: standard drill-down for therapeutic analysis
TherapeuticClass|T|K|dim_medicine.therapeutic_class|Mid hierarchy level (49 classes) for category performance
DosageForm|T|K|dim_medicine.dosage_form|Separates injectables/inhalers (handling risk) from tablets
Strength|T|K|dim_medicine.strength|Distinguishes SKU variants
RouteOfAdministration|T|K|dim_medicine.route|Clinical grouping
PackSize|I|K|dim_medicine.pack_size|Unit conversion if packs must be converted to units
BaseUnitOfMeasure|T|K|dim_medicine.base_uom|Defines what a 'pack' means across all quantity measures
PrescriptionClass|T|K|dim_medicine.prescription_class|Rx vs OTC slicing; cross-checked with sales Rx flag
ControlledMedicineFlag|T|K|dim_medicine.controlled_flag|Higher regulatory sensitivity: prioritises risk alerts
ColdChainFlag|T|K|dim_medicine.cold_chain_flag|Drives thermal profile and cold-chain KPIs
StorageMinTempC|I|K|dim_medicine.temp_min_c|Medicine-specific excursion threshold
StorageMaxTempC|I|K|dim_medicine.temp_max_c|Medicine-specific excursion threshold
MaxHumidityPct|I|K|dim_medicine.humidity_max_pct|Medicine-specific humidity threshold
ShelfLifeMonths|I|K|dim_medicine.shelf_life_months|Validates batch expiry; shelf-life consumption analysis
MinimumRemainingShelfLifeDays|I|K|dim_medicine.min_remaining_shelf_life_days|Medicine-specific sellability floor: better near-expiry rule than a flat 180 days
PrimarySupplierID|T|K|dim_medicine.primary_supplier_id|Only supplier info available (no supplier master): kept as attribute, not a dimension
PrimaryPlantID|T|K|dim_medicine.primary_plant_id|Default plant for replenishment
ManufacturingLeadTimeDays|I|K|dim_medicine.lead_time_days|Replenishment horizon in reorder logic
StandardBatchSizePacks|I|K|dim_medicine.standard_batch_size|Planned batch quantity / order-size benchmark
SafetyStockDays|I|K|dim_medicine.safety_stock_days|Target buffer that defines stockout/overstock thresholds
ReorderReviewCycleDays|I|R|-|Constant 7 for all medicines: no analytical variance; kept as config parameter
UnitManufacturingCostUSD|F|K|dim_medicine.unit_cost_usd|Cost basis for inventory valuation and company-level margin
WholesalePriceUSD|F|K|dim_medicine.wholesale_price_usd|Alternative valuation; equals sales COGS
RecommendedRetailPriceUSD|F|K|dim_medicine.retail_price_usd|Equals sales unit price; price-change tracking
ProductStatus|T|K|dim_medicine.product_status|SCD2 tracked attribute (all Active today)
EffectiveFromDate|D|X|dim_medicine.valid_from|Start of SCD2 validity
SourceSystem|T|R|-|Constant; lineage already held in raw metadata
""")

DICT["manufacturing"] = dict(file="02_manufacturing_data.csv", bk=["ManufacturingOrderID"], spec="""
ManufacturingOrderID|T|K|fact_manufacturing.manufacturing_order_id|Business key (degenerate)
ProductionBatchID|T|K|dim_batch.production_batch_id|Traceability spine: links delivery, lots, sales
MedicineID|T|K|dim_medicine FK|Conformed dimension key
GTIN14|T|R|-|Copy of master GTIN: redundant
PlantID|T|K|dim_plant FK|Production site; manufacturer delay analysis
OrderDate|D|K|fact.order_date_key|Start of order-to-release lifecycle
DemandSignalSource|T|K|dim_mfg_context|Why the batch was ordered: links production to demand (junk dim)
PlanningRunType|T|K|dim_mfg_context|Planned vs exception planning (junk dim)
ManufacturingPriority|T|K|dim_mfg_context|Priority mix (junk dim)
PlannedStartDate|D|K|fact.planned_start_date_key|Schedule adherence
PlannedCompletionDate|D|K|fact.planned_completion_date_key|Delay = actual - planned
ActualStartDate|D|K|fact.actual_start_date_key|Lead-time analysis
ActualCompletionDate|D|K|fact.actual_completion_date_key|Lead-time analysis; expiry is anchored here
PlannedQuantityPacks|I|K|fact.planned_qty_packs|Plan vs actual
ActualQuantityPacks|I|K|fact.actual_qty_packs|Production volume
RejectedQuantityPacks|I|K|fact.rejected_qty_packs|Quality loss
ReleasedQuantityPacks|I|K|fact.released_qty_packs|Sellable supply entering the chain
YieldPct|F|X|fact.yield_pct|Recomputed as released/actual (source matches 100%)
BatchStatus|T|K|dim_batch.batch_status|Released vs Rejected
QualityTestStatus|T|K|dim_batch.quality_status|Passed / Conditional pass / Failed
QualitySampleDate|D|K|fact.qc_sample_date_key|QC cycle time
BatchReleaseDate|D|K|fact.release_date_key|Earliest date stock can ship
ExpiryDate|D|K|dim_batch.expiry_date|Core of FEFO and expiry-risk analysis
StandardBatchSizePacks|I|R|-|Copy of master value: use dim_medicine
ManufacturingLeadTimeDays|I|R|-|Copy of master value: use dim_medicine
SetupHours|F|K|fact.setup_hours|Capacity / efficiency
RunHours|F|K|fact.run_hours|Capacity / efficiency
DowntimeHours|F|K|fact.downtime_hours|Plant reliability
DelayDays|I|K|fact.delay_days|Manufacturer delay KPI (verified = actual - planned completion)
DelayReason|T|X|fact.delay_reason|Root cause; literal 'None' recoded to 'No delay'
LaborCostUSD|F|K|fact.labor_cost_usd|Cost breakdown
MaterialCostUSD|F|K|fact.material_cost_usd|Cost breakdown
OverheadCostUSD|F|K|fact.overhead_cost_usd|Cost breakdown
TotalManufacturingCostUSD|F|K|fact.total_cost_usd|Batch cost (verified = sum of the three)
CostPerReleasedPackUSD|F|X|dim_batch.cost_per_pack_usd|Actual batch valuation rate; NULL for rejected batches
DeviationFlag|T|K|fact.deviation_flag|Quality deviation indicator
DeviationCategory|T|X|fact.deviation_category|Deviation root cause; 'None' recoded to 'No deviation'
SourceSystem|T|R|-|Constant (MES_QMS_INTEGRATED)
RecordCreatedTimestampUTC|TS|R|-|Source-system load timestamp used as incremental watermark; no analytic value
""")

DICT["delivery"] = dict(file="03_manufacturer_delivery_data.csv", bk=["ShipmentID","ShipmentLineNumber"], spec="""
ShipmentID|T|K|dim_shipment.shipment_id|Shipment header key; IoT join key
ShipmentLineNumber|I|K|fact.line_no|Second half of the composite key
SSCC18|T|K|dim_shipment.sscc18|GS1 logistic-unit id; text with leading zero; traceability
ManufacturingOrderID|T|K|dim_batch link|Batch-level lineage back to manufacturing
ProductionBatchID|T|K|dim_batch FK|Batch traceability
MedicineID|T|K|dim_medicine FK|Conformed dimension key
GTIN14|T|R|-|Redundant with master
OriginPlantID|T|K|dim_plant FK|Origin
OriginPlantGLN|T|X|dim_plant.gln|Attribute of plant dim, not the fact
OriginPlantName|T|X|dim_plant.plant_name|Attribute of plant dim, not the fact
DestinationWarehouseID|T|K|dim_warehouse FK|Destination
DestinationWarehouseGLN|T|X|dim_warehouse.gln|Attribute of warehouse dim
DestinationWarehouseName|T|X|dim_warehouse.warehouse_name|Attribute of warehouse dim
DestinationCity|T|X|dim_warehouse.city|Attribute of warehouse dim
DestinationState|T|X|dim_warehouse.state|Used by hospital-to-warehouse region mapping
DestinationCountryCode|T|R|-|Constant US
CarrierID|T|K|dim_carrier.carrier_id|Carrier performance
CarrierName|T|X|dim_carrier.carrier_name|Attribute of carrier dim
TransportMode|T|X|dim_carrier.transport_mode|Each carrier has exactly one mode
ColdChainRequiredFlag|T|K|dim_shipment.cold_chain_required|Defines thermal profile of the shipment
DispatchDate|D|K|fact.dispatch_date_key|Lead-time start
PromisedDeliveryDate|D|K|fact.promised_date_key|On-time baseline
ActualDeliveryDate|D|K|fact.actual_date_key|On-time / receipt date
ShipmentStatus|T|R|-|Constant Delivered
ShippedQuantityPacks|I|K|fact.shipped_qty_packs|OTIF / fill measures
ReceivedQuantityPacks|I|K|fact.received_qty_packs|Quantity entering inventory
DamagedQuantityPacks|I|K|fact.damaged_qty_packs|Handling loss (received = shipped - damaged - short)
ShortQuantityPacks|I|K|fact.short_qty_packs|Shortage
DistanceMiles|I|X|dim_shipment.distance_miles|Shipment-level attribute (repeats per line): kept in dim to avoid double counting
TransitHours|I|X|dim_shipment.transit_hours|Shipment-level attribute: kept in dim
OnTimeDeliveryFlag|T|K|dim_delivery_outcome|On-time (shipment-level) - junk dim
InFullDeliveryFlag|T|K|dim_delivery_outcome|In-full (line-level) - junk dim
OTIFFlag|T|K|dim_delivery_outcome|OTIF (verified = on-time AND in-full)
FreightCostUSD|F|K|fact.freight_cost_usd|Line-allocated freight cost: safe to sum at line grain
FreightCostPerPackUSD|F|X|fact.freight_cost_per_pack_usd|Recomputed = freight / shipped
SealNumber|T|X|dim_shipment.seal_number|Tamper-evidence identifier for traceability (shipment-level)
TemperatureMonitoringRequiredFlag|T|K|dim_shipment.monitoring_required|Cold-chain monitoring obligation
TemperatureExcursionFlag|T|Q|dim_shipment.excursion_flag_reported|Constant N for all 999 rows: kept as 'source-reported'; real excursions derived from IoT
ProofOfDeliveryFlag|T|R|-|Constant Y
DeliveryExceptionReason|T|X|dim_delivery_outcome|Root cause of late/short deliveries; 'None' recoded to 'No exception'
EPCISEventType|T|R|-|Constant text; EPCIS concept is represented by shipment/SSCC keys
SourceSystem|T|R|-|Constant (TMS_EPCIS_GATEWAY)
""")

DICT["warehouse"] = dict(file="04_warehouse_data.csv", bk=["InventorySnapshotID"], spec="""
InventorySnapshotID|T|K|fact.inventory_snapshot_id|Business key (degenerate)
SnapshotDate|D|K|fact.snapshot_date_key|Partition and time axis
WarehouseLotID|T|K|dim_lot.warehouse_lot_id|Lot-level stock visibility
InboundShipmentID|T|K|dim_lot.inbound_shipment_id|Lot -> shipment traceability
InboundShipmentLineNumber|I|K|dim_lot.inbound_line_no|Lot -> shipment line traceability
ProductionBatchID|T|K|dim_batch FK|Lot -> batch traceability
MedicineID|T|K|dim_medicine FK|Conformed dimension key
GTIN14|T|R|-|Redundant with master
WarehouseID|T|K|dim_warehouse FK|Location
WarehouseGLN|T|R|-|Held in dim_warehouse (from delivery file)
WarehouseName|T|R|-|Held in dim_warehouse
StorageZoneID|T|K|dim_storage_zone FK|Links stock to IoT zone readings (lot -> zone -> excursion exposure)
StorageCondition|T|R|-|Derivable from zone type; used by DQ only
BatchExpiryDate|D|K|dim_lot.expiry_date|Lot attribute (not repeated in fact)
DaysToExpiry|I|X|fact.days_to_expiry|Verified = expiry - snapshot date; kept as point-in-time measure for bucket filters
InventoryStatus|T|K|dim_inventory_flags|Available / Quarantined / Near expiry / Depleted / Expired
OpeningQuantityPacks|I|K|fact.opening_qty_packs|Flow reconciliation
ReceivedQuantityPacks|I|K|fact.received_qty_packs|Inbound
PutawayQuantityPacks|I|K|fact.putaway_qty_packs|Putaway accuracy / dock-to-stock
QuarantineQuantityPacks|I|K|fact.quarantine_qty_packs|Unusable stock held for QA
AvailableQuantityPacks|I|K|fact.available_qty_packs|Sellable stock: the basis of stockout and DOI
ReservedQuantityPacks|I|K|fact.reserved_qty_packs|Committed stock
PickedQuantityPacks|I|K|fact.picked_qty_packs|Picking activity
ShippedQuantityPacks|I|K|fact.shipped_qty_packs|Outbound = demand proxy for days-of-inventory
TransferInQuantityPacks|I|K|fact.transfer_in_qty_packs|Inter-warehouse movement (no counterpart id: cannot trace)
TransferOutQuantityPacks|I|K|fact.transfer_out_qty_packs|Inter-warehouse movement
DamagedQuantityPacks|I|K|fact.damaged_qty_packs|Loss
ExpiredQuantityPacks|I|K|fact.expired_qty_packs|Expiry write-off
AdjustmentQuantityPacks|I|K|fact.adjustment_qty_packs|Stock adjustments
ClosingQuantityPacks|I|K|fact.closing_qty_packs|On-hand stock; verified identity with flows
StockoutFlag|T|Q|dim_inventory_flags|Lot-level and set only on a lot's last row: kept as source-reported; true stockout computed per medicine x warehouse x day
NearExpiryFlag|T|Q|dim_inventory_flags|Verified = DaysToExpiry<=180 and closing>0; kept as reported, buckets recomputed
FEFOComplianceFlag|T|Q|dim_inventory_flags|Unverifiable (no pick sequence; unrelated to observable allocation): kept as source-reported only
CycleCountPerformedFlag|T|K|dim_inventory_flags|Inventory accuracy programme
CycleCountVariancePacks|I|K|fact.cycle_count_variance_packs|Inventory accuracy
DockToStockHours|F|K|fact.dock_to_stock_hours|Receiving efficiency (only on receipt rows)
OrderPickingAccuracyPct|F|K|fact.picking_accuracy_pct|Warehouse performance
AllocatedBinCapacityPacks|I|K|fact.bin_capacity_packs|Space utilisation at lot level
WarehouseTotalCapacityPacks|I|X|dim_warehouse.total_capacity_packs|Warehouse attribute: utilisation = stock / capacity
WarehouseActivityStatus|T|K|dim_inventory_flags|Operational context
SourceSystem|T|R|-|Constant (WMS_DAILY_SNAPSHOT)
""")

DICT["sales"] = dict(file="05_pharmacy_sales_data.csv", bk=["SalesTransactionID"], spec="""
SalesTransactionID|T|K|fact.sales_transaction_id|Business key (degenerate)
SalesDate|DM|X|fact.sales_date_key|Text M/D/YYYY parsed to a real date
SalesTimestampUTC|TS|K|fact.sales_ts|Time-of-day analysis; verified to match SalesDate
SalesChannel|T|X|dim_channel|Combined with PharmacyType to derive Retail/Hospital/E-commerce
PharmacyID|T|K|dim_pharmacy FK|Point of sale
PharmacyGLN|T|E|-|Corrupted by Excel (9.506E+11); real value recovered from reference file into dim_pharmacy
PharmacyName|T|X|dim_pharmacy.pharmacy_name|Attribute of pharmacy dim
PharmacyType|T|X|dim_pharmacy.pharmacy_type|Chain / Independent / Hospital; drives channel
HospitalID|T|X|dim_pharmacy.hospital_id|Links hospital pharmacies to dim_hospital (NULL for retail)
PharmacyCity|T|X|dim_pharmacy.city|Attribute of pharmacy dim
PharmacyState|T|X|dim_pharmacy.state|Regional analysis
CountryCode|T|E|-|Constant US
PharmacyOrderID|T|K|fact.pharmacy_order_id|Degenerate: groups sales lines of one replenishment order
PharmacyDeliveryID|T|K|fact.pharmacy_delivery_id|FK to fact_pharmacy_delivery (delivery attributes live there)
PharmacyDeliveryDate|DM|X|fact_pharmacy_delivery.date_key|Delivery attribute: moved to delivery fact (repeated on every sales line)
DeliveryQuantityPacks|I|X|fact_pharmacy_delivery.delivery_qty_packs|Delivery measure repeated on every sales line: summing it here inflates by 132x
DeliveryOTIFFlag|T|X|fact_pharmacy_delivery.otif_flag|Delivery attribute: moved to delivery fact
WarehouseLotID|T|K|dim_lot FK|Sale -> lot -> batch -> manufacturing traceability
SourceWarehouseID|T|E|-|Derivable from the lot; used by DQ only
ProductionBatchID|T|K|dim_batch FK|Batch traceability (affected-batch -> sold analysis)
MedicineID|T|K|dim_medicine FK|Conformed dimension key
GTIN14|T|E|-|Corrupted by Excel (9.506E+12): recovered from dim_medicine
DiseaseCategory|T|E|-|Redundant with dim_medicine
GenericName|T|E|-|Redundant with dim_medicine; DQ cross-check only
BatchExpiryDate|DM|E|-|Redundant with dim_batch; DQ cross-check only
DaysToExpiryAtSale|I|K|fact.days_to_expiry_at_sale|Verified = expiry - sale date: measures selling close to expiry
QuantitySoldPacks|I|K|fact.qty_sold_packs|Volume
UnitRetailPriceUSD|F|K|fact.unit_retail_price_usd|Equals master RRP in 100% of rows
GrossSalesAmountUSD|F|K|fact.gross_sales_usd|Revenue before discount
DiscountAmountUSD|F|K|fact.discount_usd|Promotion effectiveness
NetSalesAmountUSD|F|K|fact.net_sales_usd|Primary revenue measure
SalesTaxUSD|F|K|fact.sales_tax_usd|Excluded from revenue
CostOfGoodsSoldUSD|F|K|fact.cogs_usd|Equals wholesale price x qty: margin is retail margin over wholesale
GrossMarginUSD|F|K|fact.gross_margin_usd|Verified = net - COGS
PromotionCode|T|X|dim_sales_profile|Literal 'None' recoded to 'No promotion'
PrescriptionRequiredFlag|T|K|dim_sales_profile|Rx mix
PrescriptionID|T|R|-|Unique per sale (500k distinct): no analytic grouping value; patient-linked in real life
CustomerSegment|T|K|dim_sales_profile|Demand segmentation
PayerType|T|K|dim_sales_profile|Payer mix
PaymentMethod|T|K|dim_sales_profile|Payment mix
EcommerceDeliveryStatus|T|K|dim_sales_profile|Needed to separate 'Returned to sender' from realised revenue
ReturnFlag|T|K|dim_sales_profile|Return indicator
ReturnedQuantityPacks|I|K|fact.returned_qty_packs|Returned volume
SaleStatus|T|K|dim_sales_profile|Completed / Partially returned
SourceSystem|T|R|-|Constant per channel: already captured by dim_channel
""")

DICT["hospital"] = dict(file="06_hospital_demand_data.csv", bk=["HospitalDemandRecordID"], spec="""
HospitalDemandRecordID|T|K|fact.hospital_demand_record_id|Business key (degenerate)
DemandMonth|D|K|fact.month_date_key|First day of month: grain of the fact
HospitalID|T|K|dim_hospital FK|Conformed dimension key
HospitalGLN|T|X|dim_hospital.gln|Attribute of hospital dim
HospitalName|T|X|dim_hospital.hospital_name|Attribute of hospital dim
HospitalType|T|X|dim_hospital.hospital_type|Peer-group comparison
HospitalPharmacyID|T|X|dim_hospital.pharmacy_id|Joins hospital to its pharmacy in sales
City|T|X|dim_hospital.city|Attribute of hospital dim
State|T|X|dim_hospital.state|Drives hospital -> warehouse region mapping
CountryCode|T|R|-|Constant US
LicensedBeds|I|X|dim_hospital.licensed_beds|Normalises demand per bed (SCD2)
ICUBeds|I|X|dim_hospital.icu_beds|Critical-care demand driver (SCD2)
AverageOccupancyRatePct|I|X|dim_hospital.avg_occupancy_pct|Demand driver (SCD2)
TraumaLevel|T|X|dim_hospital.trauma_level|Literal 'None' recoded to 'Not a trauma centre'
CatchmentPopulation|I|X|dim_hospital.catchment_population|Demand per capita
MedicineID|T|K|dim_medicine FK|Conformed dimension key
GTIN14|T|R|-|Redundant with master
GenericName|T|R|-|Redundant with master
DiseaseCategory|T|R|-|Redundant with master
ICD10Category|T|R|-|Redundant with master
EstimatedDiseaseCases|I|Q|fact.est_disease_cases|Likely disease-level repeated per medicine: stored but treated as NON-additive
DiseaseRelatedAdmissions|I|Q|fact.disease_admissions|Likely disease-level repeated per medicine: NON-additive
OutpatientEncounters|I|Q|fact.outpatient_encounters|Likely disease-level repeated per medicine: NON-additive
ForecastDemandPacks|I|K|fact.forecast_demand_packs|Forecast accuracy
RequestedQuantityPacks|I|K|fact.requested_qty_packs|Demand signal sent to supply chain
ApprovedQuantityPacks|I|K|fact.approved_qty_packs|Approval stage
ReceivedQuantityPacks|I|K|fact.received_qty_packs|Supply actually received
EmergencyRequestQuantityPacks|I|K|fact.emergency_qty_packs|Demand volatility signal
OpeningStockPacks|I|K|fact.opening_stock_packs|Semi-additive stock measure
DispensedQuantityPacks|I|K|fact.dispensed_qty_packs|Stock identity uses dispensed (not consumed)
ConsumedQuantityPacks|I|K|fact.consumed_qty_packs|Actual consumption: comparator for forecast
WastageQuantityPacks|I|K|fact.wastage_qty_packs|Expiry/handling waste at hospital
ClosingStockPacks|I|K|fact.closing_stock_packs|Semi-additive stock measure
UnfulfilledDemandPacks|I|K|fact.unfulfilled_demand_packs|Unmet demand (sparse: 83 of 27,216 rows)
StockoutDays|I|K|fact.stockout_days|Stockout duration
ServiceLevelPct|F|Q|fact.service_level_pct_reported|Source-reported; formula not reproducible, own fill-rate KPI computed
MedicationRequestStatus|T|K|dim_demand_status|Completed / Partially fulfilled (junk dim)
FormularyStatus|T|K|dim_demand_status|Formulary / Restricted / Non-formulary (junk dim)
AverageLeadTimeDays|I|K|fact.avg_lead_time_days|Hospital-side replenishment lead time
DemandTrendIndex|F|Q|fact.demand_trend_index|Synthetic seasonality index with unclear baseline: kept non-additive for seasonality views
SourceSystem|T|R|-|Constant
""")

DICT["iot"] = dict(file="07_iot_streaming_data.csv", bk=["SensorReadingID"], spec="""
SensorReadingID|T|K|fact.sensor_reading_id|Business key (degenerate)
DeviceID|T|K|dim_device.device_id|Device health and reading attribution
DeviceType|T|K|dim_device.device_type|Warehouse logger vs multi-sensor GPS logger
AssetType|T|K|dim_device.asset_type|WarehouseZone vs Shipment
ShipmentID|T|K|dim_shipment FK|In-transit link to shipments, lots and batches
SSCC18|T|R|-|Redundant with dim_shipment; CSV value is a text with a leading zero
WarehouseID|T|K|dim_warehouse FK|Warehouse monitoring
StorageZoneID|T|K|dim_storage_zone FK|Zone-level monitoring; link to lots stored there
EventTimestampUTC|TS|K|fact.event_ts|True event time: basis of exposure duration
IngestionTimestampUTC|TS|K|fact.ingestion_ts|End-to-end latency metric
EventSequenceNumber|I|R|-|Ordering/dedup aid used in staging only
TemperatureC|F|K|fact.temperature_c|Core measure
RelativeHumidityPct|F|K|fact.humidity_pct|Core measure
Latitude|F|K|fact.latitude|In-transit position (zones have fixed coordinates)
Longitude|F|K|fact.longitude|In-transit position
DoorOpenFlag|T|K|dim_reading_status|Door-open handling indicator
ShockG|F|K|fact.shock_g|Handling shock: threshold 2.5 g inferred from source flag
BatteryLevelPct|F|K|fact.battery_pct|Device health (monitoring reliability)
SignalStrengthDbm|I|R|-|Network diagnostic, no supply-chain analytic value
StorageMinTempC|I|X|-|Thresholds are recomputed from dim_medicine/zone; source values used for reconciliation
StorageMaxTempC|I|X|-|As above
MaxHumidityPct|I|X|-|As above
TemperatureBreachFlag|T|Q|dim_reading_status|Source-reported; recomputed and reconciled (100% match)
HumidityBreachFlag|T|Q|dim_reading_status|Source-reported; recomputed and reconciled (100% match)
ThresholdBreachFlag|T|Q|dim_reading_status|Source-reported: includes shock > 2.5 g (undocumented)
AlertSeverity|T|K|dim_reading_status|Normal / Warning / Critical
ReadingQuality|T|K|dim_reading_status|Valid / Suspect: suspect readings must not confirm excursions
DataLatencySeconds|I|K|fact.latency_s|Pipeline latency / late-arrival monitoring
LateArrivalFlag|T|K|dim_reading_status|Late-arriving data indicator
SourceStream|T|R|-|Topic name; implied by AssetType
""")

TYPE_MAP = {"T": "TEXT", "I": "BIGINT", "F": "DOUBLE PRECISION", "D": "DATE", "DM": "DATE", "TS": "TIMESTAMP"}
KEEP = {"K", "X", "Q"}


def columns(domain):
    out = []
    for ln in DICT[domain]["spec"].strip().splitlines():
        c, t, d, tgt, why = [x.strip() for x in ln.split("|", 4)]
        out.append(dict(column=c, type=t, decision=d, target=tgt, reason=why))
    return out


def raw_columns(domain):
    return [c["column"] for c in columns(domain)]


def stg_columns(domain):
    """Columns persisted in the typed staging layer (keep / transform / investigate)."""
    return [c for c in columns(domain) if c["decision"] in KEEP or c["column"] in DICT[domain]["bk"]]


def type_of(domain):
    return {c["column"]: c["type"] for c in columns(domain)}

DOMAINS = list(DICT.keys())
LOAD_ORDER = ["master", "manufacturing", "delivery", "warehouse", "hospital", "sales", "iot"]
