# Internal purchase baseline for a future Finance comparison

**Status: internal baseline calculated; external Finance reconciliation pending because no Finance ledger or accounting definitions were provided.** This is a valuation of simulator purchase events. It is not confirmed accounting revenue, settled cash, or a reconciliation to Finance.

## Current internal purchase baseline

Snapshot queried on 2026-12-20 from `kloudkart.raw_events`, including the Kafka stretch feed:

- Purchase event rows: **4,313**, with **4,313 distinct event IDs**. Event IDs are not order references; the data has no `order_id` or Finance transaction reference.
- Purchase units: **5,991** (`sum(quantity)`).
- Known-price extended purchase-event value: **GHS 8,061,669.27**, calculated as `sum(quantity * unit_price_ghs)` for purchase rows with a numeric normalized price.
- Purchase events without a numeric price: **16** (seven `unparseable`, nine `missing`). Eight blank-price legacy rows had previously inherited the misleading `parsed` default; `jobs/schema.sql` now repairs those historical labels and enforces that `parsed` pairs with a numeric price while `missing`/`unparseable` pair with NULL.
- Currency inputs: 4,254 labeled GHS, 54 labeled GHp (normalized to GHS in `unit_price_ghs`), and 5 with no currency label. These categories sum to all 4,313 purchase rows.
- The estimate excludes rows without numeric prices. It does not determine whether the event price represents list price or paid price, and does not account for discounts, taxes, shipping, refunds, cancellations, chargebacks, fees, or settlement timing.

The reproducible query is `jobs/finance_purchase_summary.sql`. It emits daily/category rows and an overall baseline, including missing-price counts. Use the same date range, timezone, currency conversion and status rules on both sides if Finance later provides a ledger.

## Daily baseline

Activity date is derived from `event_time` in `Africa/Accra`.

| Activity date | Purchase events | Units | Events without numeric price | Known-price extended value (GHS) |
|---|---:|---:|---:|---:|
| 2026-12-17 | 11 | 12 | 0 | 25,446.60 |
| 2026-12-18 | 4,268 | 5,936 | 15 | 7,994,471.86 |
| 2026-12-19 | 26 | 34 | 1 | 23,277.87 |
| 2026-12-20 | 8 | 9 | 0 | 18,472.94 |
| **Total** | **4,313** | **5,991** | **16** | **8,061,669.27** |

The known-price total is partial because SQL `SUM` excludes rows with a null numeric price. Do not interpret it as complete gross sales or booked revenue.

## What would be needed for Finance reconciliation

Finance should provide the ledger extract for the same date range with, where available:

- transaction, order or settlement reference and any mapping to `event_id`;
- transaction timestamp and reporting timezone/date rule;
- gross or net amount, currency, and whether amounts are line-level or order-level;
- paid, pending, void, cancelled, refund, chargeback and settlement statuses;
- tax, discount, shipping and fee treatment;
- the agreed comparison grain and tolerance.

Once received, compare records by an agreed stable key first. If Finance cannot map rows, compare daily totals under agreed currency and status rules, then investigate variances at a coarser grain; that will not establish event-level matching. Keep missing-price events in an exception list rather than silently assigning zero.

## Conclusion

The internal baseline is complete for the available event data. The external Finance comparison remains pending until the ledger and accounting definitions are supplied. This is the appropriate substitute evidence for now; it must not be described as a completed Finance reconciliation.
