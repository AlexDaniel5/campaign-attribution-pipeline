# Pipeline run 01e340313d6b - unknown campaign id (dbt fails) extract 2026-10-23: FAILED

**Error:** dbt build failed (2 nodes: relationships_stg_campaign_members_campaign_id__campaign_id__ref_stg_campaigns_, relationships_int_campaign_touches_campaign_id__campaign_id__ref_stg_campaigns_)

**Rolled back:** the warehouse was restored to its state before this delivery (checkpointed tables restored, this load's feed rows and quarantined rows deleted, models rebuilt). Fix the cause and deliver the extract again.

## Load
- loaded at 2026-10-24 06:00:00 (load id 01e340313d6b)
- raw_campaigns: 30 rows
- raw_leads: 19,935 rows
- raw_contacts: 737 rows
- raw_campaign_members: 950 rows
- raw_opportunities: 736 rows
- quarantined: raw_campaign_members: touch_date x1 (raw.raw_rejected_rows)

## Execution
- checkpoint: 0.1s
- load: 0.2s
- dbt: 5.3s
- rollback: 4.4s
- dbt as_of_date: 2026-10-23
- dbt nodes: fail=2, pass=78, skipped=211, success=11
- slowest nodes: snp_campaigns (0.23s), snp_opportunities (0.20s), int_campaign_touches (0.14s), fct_opportunity_history (0.10s), stg_campaigns (0.09s)

## Failures
- **test.campaign_attribution.relationships_stg_campaign_members_campaign_id__campaign_id__ref_stg_campaigns_.ee5fd7096a** (fail, models/staging/_staging.yml): Got 1 result, configured to fail if != 0
  - what to check: Campaign members reference campaigns that are not in raw_campaigns: the campaigns extract is incomplete, late, or the member feed carries a bad id. Compare the failing campaign_ids with raw.raw_campaigns.
  - failing row: {"from_field": 9999}
- **test.campaign_attribution.relationships_int_campaign_touches_campaign_id__campaign_id__ref_stg_campaigns_.0672d635fe** (fail, models/intermediate/_intermediate.yml): Got 1 result, configured to fail if != 0
  - what to check: A foreign key points to a missing parent row: check that the parent extract was delivered complete for the same date.
  - failing row: {"from_field": 9999}

## Data quality and volume
- feed_new: 940
- feed_updates: 0
- feed_corrections: 0
- feed_duplicates: 10
- feed_stale: 0
- opportunities_new: 8
- opportunities_deleted: 1
- opportunities_changed: 22
- opportunities_silent_changes: 0
- campaigns_new: 0
- campaigns_deleted: 0
- campaigns_changed: 0
- campaigns_silent_changes: 0
- rows_rejected: 1
