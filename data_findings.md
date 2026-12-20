# Data findings

## Scope and reconciliation

The baseline replay/load corpus, processed before the optional-price correction, contains 141,571 input rows in 1,734 landed files. The generator truth manifests and parsed-file profile agree on the total. Its PostgreSQL ledger reconciled every row:

- 141,571 input = 139,902 syntactically valid rows + 1,669 quarantined rows.
- 139,902 valid rows = 135,303 unique raw events + 4,599 duplicate event identities.
- Category scoreboard totals equal grouped counts from the 135,303 raw events.

The baseline corpus combines the initial cohort, a repeated cohort run, exact re-upload files, paced load cohorts and a short recovery feed. It is a deterministic simulator corpus, not a production day. At the end of the Drill 1 rehearsal, the single-checkpoint ledger reconciled to 151,685 inputs = 149,915 valid + 1,770 quarantined, and 149,915 valid = 145,172 unique raw events + 4,743 duplicate rows. Later self-run drills used overlapping checkpoints and added feed cohorts; raw_events was 145,776 at the cold-test close and 146,100 after the watcher smoke/recovery cohorts on 2026-12-19. The optional Kafka stretch later raised the current raw_events count to 146,456 on 2026-12-20. Do not sum the full multi-checkpoint ledger as if it represented one ingestion pass. The lifetime and daily scoreboards reconcile to raw_events. The internal purchase baseline and Finance-ledger limitation are documented in docs/finance_reconciliation.md.

## Findings ranked by business risk

| Rank | Finding and evidence | Effect if uncaught | Handling |
|---|---|---|---|
| 1 | Repeated event IDs: 4,664 repeated-ID row occurrences across the landed files, spanning 2,993 IDs. The streaming ledger classified 4,599 syntactically valid rows as duplicate identities; additional repeats were malformed rows and stayed quarantined. | Raw purchases and category totals can be inflated by a batch retry or a different-name re-upload. | PostgreSQL event_id primary key; scoreboard increments only for raw rows newly inserted in the same transaction. Exact re-upload left the raw and category totals unchanged. |
| 2 | Event labels are inconsistent. The corpus contains view, View, PAGE_VIEW and product_view; add_to_cart, cart_add and AddToCart; purchase, Purchase, PURCHASE and checkout. | A filter for only one spelling understates views, carts or purchases, with the largest relative impact on purchase conversion. | Normalize all observed spellings to three canonical event types before storage. |
| 3 | Invalid event timestamps: 439 rows, including 95 blank values and 344 impossible or unparseable values. Valid late events are common: 4,946 stored events were over one minute older than their file landing time, 555 were over one hour old, and the maximum observed delay was 30 hours 6 minutes. | Bad times corrupt time-window and daily reporting. Dropping valid late events would understate historical activity and purchases. | Quarantine missing/unparseable timestamps. Keep valid late events, retain event_time and file landing time, and do not use a dropping watermark for the all-time scoreboard. |
| 4 | Quantity is zero or negative in 724 input rows (0: 249, -1: 251, -2: 224). The database recorded 721 as invalid_quantity; the remainder were too short to parse the quantity field. | Counting these as legitimate purchase units can distort item totals; dropping them can understate event counts. | Quarantine rows with invalid quantity. Scoreboard counts represent accepted event records, not quantity units. |
| 5 | Money is inconsistent. 1,537 baseline rows use GHp; 355 rows had a non-empty unparseable price. | Treating pesewas as cedis makes revenue 100 times too high. Rejecting a bad optional price also suppresses a valid shopper action. | Convert GHp input to GHS by dividing by 100; accept observed GHS prefixes and comma grouping. The corrected parser preserves the event, raw price and a unit_price_quality flag, with a NULL numeric price when parsing fails. A 1,727-row focused feed confirmed one unparseable-price event was stored and counted. The 355 historical quarantined rows were replayed through the corrected parser; 341 were inserted from the recovery file and 14 were duplicate identities. |
| 6 | File and row shape varies: 19 files have no header, 16 have an extra header column, 1,241 data rows have 13 columns, and 323 rows are shorter than 12 columns. 154 rows were too short to contain the required fields. | A fixed-position reader can shift values or silently lose records. | Detect an optional header, parse CSV quoting, ignore fields beyond the known 12, pad missing optional trailing fields, and quarantine rows missing required fields. |
| 7 | Category spelling variants occur in 707 rows, including case, ampersand and trailing-space variants. | Category totals fragment and a promotion looks weaker than it is. | Normalize observed aliases to four canonical categories; unknown categories are quarantined. |
| 8 | Product and session identifiers are incomplete or outside the supplied catalogue: 544 accepted rows have no product_id, 440 have an out-of-catalogue product_id, and 571 have no session_id. | Product-level and session-level conversion analysis may be incomplete. Category event counts remain usable because these identifiers are not their grouping key. | Preserve optional IDs without inventing values. Do not use this scoreboard as a product catalogue or unique-shopper conversion report. |

## Detection notes

The feed generator source documents the deliberate defects. The corpus profile counted actual headers, row widths, IDs, labels, currencies, quantities and timestamp shapes. The database quarantine reasons and ingestion ledger provide a second count. Current quarantine reasons are: invalid_event_time 346, invalid_quantity 729, invalid_unit_price 355, missing_event_time 97, too_few_columns 155. The 355 invalid-price entries are historical dispositions from the baseline run. A correction file replayed those raw rows through the updated parser: 341 were inserted and 14 were duplicate identities; the original quarantine records remain as the disposition of those earlier arrivals. The updated parser now stores bad optional prices as NULL with raw text and a quality flag. CSV parsing preserves quoted city values containing commas.

The first 1,622-row feed contained 10 repeated IDs, 22 quarantined rows and 1,590 raw events. The explicit re-upload copied old content under new filenames. It did not change raw event or scoreboard totals.

## Additional improvement

The category_funnel SQL view exposes category-level view-to-cart and cart-to-purchase event-count ratios. These are directional ratios of event counts, not unique-shopper conversion rates, because the feed does not provide a reliable deduplicated shopper identity for every row.

## Limitations

The simulator's replay safety test establishes safety for stable event_id values and exact content replay. A repeated ID with changed event content is treated as the same identity and the first stored version wins; the current implementation does not persist a separate payload-conflict report. The lab did not include Finance's daily ledger, so purchase totals were reconciled internally, not against Finance. No real shopper or production-day data was supplied.
