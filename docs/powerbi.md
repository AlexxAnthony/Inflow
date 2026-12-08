# Power BI report

Connect to the `inflow.gold` schema (see setup step 5), or for offline work load the CSVs
from `data/gold_csv/` after running `scripts/run_local.py`.

## Model

| Table | Grain | Relationships |
|---|---|---|
| `channel_daily` | date × channel | `date` → Date table |
| `fund_flows_daily` | date × fund | `date` → Date table |
| `email_campaign_performance` | one row per send | `send_date` → Date table |
| `mmm_weekly` | week | `week_start` → Date table (week) |
| `funnel_monthly` | month × segment | `month` → Date table |
| `attribution` | model × channel | none (slice by `model`) |
| `contact_engagement` | adviser | none |

Create a Date table with `CALENDARAUTO()` and mark it as a date table.

## Measures (DAX)

```DAX
Spend = SUM(channel_daily[spend_gbp])
Sessions = SUM(channel_daily[sessions])
Conversions = SUM(channel_daily[conversions])
Cost per Conversion = DIVIDE([Spend], CALCULATE([Conversions], channel_daily[is_paid] = TRUE()))

Gross Subscriptions = SUM(fund_flows_daily[gross_subscriptions_gbp])
Net Flows = SUM(fund_flows_daily[net_flows_gbp])
Net Flows YoY % =
    VAR prior = CALCULATE([Net Flows], SAMEPERIODLASTYEAR('Date'[Date]))
    RETURN DIVIDE([Net Flows] - prior, ABS(prior))

Email Open Rate = DIVIDE(SUM(email_campaign_performance[unique_opens]), SUM(email_campaign_performance[delivered]))
Email Click Rate = DIVIDE(SUM(email_campaign_performance[unique_clicks]), SUM(email_campaign_performance[delivered]))
```

## Suggested pages

1. **Overview:** net flows trend with ISA season shaded, spend vs gross subscriptions by week,
   KPI cards (spend, net flows, cost per conversion, YoY).
2. **Channels:** spend, sessions, conversions and cost per conversion by channel; daily trend
   with a channel slicer.
3. **Email:** open/click rate by campaign type, top campaigns by influenced subscriptions.
4. **Advisers:** funnel by segment (emailed → clicked → visited → converted → invested),
   engagement tier counts, a table of Hot advisers for the sales team.
5. **Attribution vs reality:** last-touch vs linear share by channel. Put the MMM results
   from Adstock next to it. This page is the main talking point of the project.
6. **Data quality:** `ops.dq_results` showing rows quarantined per rule per run.
