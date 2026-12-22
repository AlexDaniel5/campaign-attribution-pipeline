# Pipeline operations report

## Outcomes

- **17 runs**: 4 failed, 1 loaded, 6 success, 6 warning; 4 rolled back.
- Success rate of built runs: 75%
- Rows loaded: 353,486; quarantined: 3.

## Freshness

- Marts are current to extract **2026-10-24** (58 days before 2026-12-21).
- The newest delivery is built.

## Runs

| extract | label | status | rows loaded | quarantined | feed new/upd/corr/stale/dup | load s | dbt s | dbt failures | warnings |
|---|---|---|---|---|---|---|---|---|---|
| 2026-10-12 | initial load | success | 67,226 | 0 | 46,624/0/0/0/0 | 0.4 | 12.3 | 0 | 0 |
| 2026-10-13 | daily | success | 21,064 | 0 | 374/2/0/0/7 | 0.3 | 9.0 | 0 | 0 |
| 2026-10-14 | duplicate re-delivery | success | 21,507 | 0 | 366/0/0/0/395 | 0.2 | 9.2 | 0 | 0 |
| 2026-10-15 | stale re-delivery | success | 21,239 | 0 | 399/0/0/5/8 | 0.2 | 9.3 | 0 | 0 |
| 2026-10-16 | corrections | warning | 21,325 | 0 | 402/1/5/0/10 | 0.2 | 9.2 | 0 | 1 |
| 2026-10-18 | daily (day 5 missing) | warning | 21,581 | 0 | 522/1/0/0/8 | 0.3 | 9.4 | 0 | 1 |
| 2026-10-19 | schema change (renamed column) | failed (rolled back) | 0 | 0 | -/-/-/-/- | 0.0 | 0.0 | 1 | 0 |
| 2026-10-19 | retry after schema fix | warning | 21,673 | 0 | 541/0/0/0/14 | 0.3 | 9.3 | 0 | 1 |
| 2026-10-20 | unmapped channel (dbt fails) | failed (rolled back) | 21,787 | 0 | 570/0/0/0/13 | 0.2 | 4.9 | 2 | 0 |
| 2026-10-20 | retry after channel fix | warning | 21,787 | 0 | 570/0/0/0/13 | 0.2 | 9.5 | 0 | 1 |
| 2026-10-21 | additive column + malformed rows | warning | 21,946 | 2 | 660/2/0/0/13 | 0.2 | 9.3 | 0 | 2 |
| 2026-10-17 | late backfill of day 5 | success | 454 | 0 | 438/0/0/0/16 | 0.1 | 7.5 | 0 | 0 |
| 2026-10-22 | load only (orchestrator outage) | loaded | 22,106 | 0 | 746/0/0/0/6 | 0.3 | 0.0 | 0 | 0 |
| 2026-10-23 | unknown campaign id (dbt fails) | failed (rolled back) | 22,388 | 1 | 940/0/0/0/10 | 0.3 | 5.3 | 2 | 0 |
| 2026-10-23 | retry after fixing campaign id | warning | 22,387 | 0 | 939/0/0/0/10 | 0.2 | 9.5 | 0 | 1 |
| 2026-10-24 | crash after load | failed (rolled back) | 0 | 0 | -/-/-/-/- | 0.0 | 0.0 | 0 | 0 |
| 2026-10-24 | re-delivery after crash | success | 25,016 | 0 | 1,182/0/0/0/7 | 0.3 | 9.3 | 0 | 0 |

Upstream columns ignored (schema drift to review):
- 2026-10-21: {"raw_campaign_members": ["utm_source"]}

## Row-count changes (successful runs)

| extract | label | touches | leads | opportunities | snapshot_opportunity_versions |
|---|---|---|---|---|---|
| 2026-10-13 | daily | +374 | +75 | +2 | +9 |
| 2026-10-14 | duplicate re-delivery | +366 | +59 | +3 | +11 |
| 2026-10-15 | stale re-delivery | +399 | +67 | +7 | +22 |
| 2026-10-16 | corrections | +402 | +72 | +4 | +19 |
| 2026-10-18 | daily (day 5 missing) | +522 | +123 | +10 | +38 |
| 2026-10-19 | retry after schema fix | +541 | +58 | +5 | +14 |
| 2026-10-20 | retry after channel fix | +570 | +72 | +7 | +21 |
| 2026-10-21 | additive column + malformed rows | +660 | +57 | +5 | +16 |
| 2026-10-17 | late backfill of day 5 | +438 | +0 | +0 | +0 |
| 2026-10-23 | retry after fixing campaign id | +1,685 | +146 | +10 | +50 |
| 2026-10-24 | re-delivery after crash | +1,182 | +65 | +6 | +21 |

## Data-quality checks not passing

| check | status | runs |
|---|---|---|
| feed_continuity | warn | 4 |
| deleted opportunities | warn | 1 |
| quarantined rows | warn | 1 |
| silent opportunities corrections | warn | 1 |

## Most frequent failures (dbt nodes and loads)

| node | runs | what to check |
|---|---|---|
| load | 1 | Nothing was written (the load is one transaction). Fix the file as described and deliver it again. |
| not_null_stg_campaigns_channel | 1 | A campaign's channel label is not in seeds/channel_mapping.csv. If the channel is new and legitimate, add a row for it (channel and channel_group) and re-run; otherwise correct the label in the CRM. |
| not_null_stg_campaigns_channel_group | 1 | A campaign's channel label is not in seeds/channel_mapping.csv. If the channel is new and legitimate, add a row for it (channel and channel_group) and re-run; otherwise correct the label in the CRM. |
| relationships_int_campaign_touches_campaign_id__campaign_id__ref_stg_campaigns_ | 1 | A foreign key points to a missing parent row: check that the parent extract was delivered complete for the same date. |
| relationships_stg_campaign_members_campaign_id__campaign_id__ref_stg_campaigns_ | 1 | Campaign members reference campaigns that are not in raw_campaigns: the campaigns extract is incomplete, late, or the member feed carries a bad id. Compare the failing campaign_ids with raw.raw_campaigns. |

## Failed runs

- 2026-10-19 (schema change (renamed column)): load failed: raw_opportunities: missing required columns ['amount_usd']. Unexpected columns ['amount'] may be renames of the missing ones: map them in the extract job or update TABLE_DDL in campaign_attribution/loader.py and the dbt source/staging model together.
- 2026-10-20 (unmapped channel (dbt fails)): dbt build failed (2 nodes: not_null_stg_campaigns_channel, not_null_stg_campaigns_channel_group)
- 2026-10-23 (unknown campaign id (dbt fails)): dbt build failed (2 nodes: relationships_stg_campaign_members_campaign_id__campaign_id__ref_stg_campaigns_, relationships_int_campaign_touches_campaign_id__campaign_id__ref_stg_campaigns_)
- 2026-10-24 (crash after load): run did not finish; recovered from checkpoint on the next start; re-deliver the 2026-10-24 extract

## Attribution drift between successful runs

Largest move: **markov** on 2026-10-21, 1.3% of credit changed campaign (total variation distance; campaigns entering the share history count as moved).

| model | share moved at 2026-10-24 |
|---|---|
| first_touch | 0.21% |
| last_touch | 0.24% |
| linear | 0.14% |
| markov | 0.27% |
| time_decay | 0.22% |
| u_shaped | 0.16% |
| w_shaped | 0.17% |

## Performance

- Latest successful dbt build: 9.3s vs median 9.3s of earlier runs (1.00x), within the usual range.

## Incremental vs full refresh

Last reconciliation 2026-12-21 22:25 (as of 2026-10-24, 8s): incremental state equals a full refresh.
