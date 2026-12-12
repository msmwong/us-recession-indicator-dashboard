# US Recession Indicator Monitor

A **zero-dependency Python + self-contained HTML** macroeconomic dashboard tracking **both Economic-Based and Market-Based US recession indicators** with the highest historical explanatory power for looming US recessions, modeled after [`us-labour-market-dashboard`](https://github.com/msmwong/us-labour-market-dashboard) and [`us-global-inflation-dashboard`](https://github.com/msmwong/us-global-inflation-dashboard).

## Features

- **Zero external dependencies**:
  - Data pipeline (`update_dashboard.py`) uses Python 3 standard library + `curl` (frequency-batched CSV/ZIP FRED downloads + automatic single-series fallback + `urllib` fallback) — zero API keys required.
  - Self-contained zero-CDN HTML dashboards (`index.html` and `us_recession_indicator_dashboard.html`) with inline SVG charts, embedded JSON (`data/recession_data.json`), NBER recession shading (`USREC`), hover crosshairs, Dark/Light theme toggle, timeframe switcher (`1Y`, `3Y`, `5Y`, `10Y`, `MAX`), `Trim 2020 COVID` Y-axis scale clamp, on-demand refresh modal, and one-click CSV export.
- **Composite Recession Risk Engine & Historical Explanatory Validation (2000–Present)**:
  - Blends **50% Economic Pillar + 50% Market Pillar** into a transparent **0–100 Composite Recession Risk Score** backtested monthly across three NBER recessions (2001 Dot-Com, 2007–09 GFC, 2020 COVID).
  - Computes live **empirical ROC-AUC** (both 12-Month-Ahead Leading AUC and Real-Time Coincident AUC) against NBER recessions directly in Python.
- **Pillar 1 — Economic-Based Indicators (8 Core Signals + NBER Big-4 Coincident Suite)**:
  - **Sahm Rule (`SAHMREALTIME`)** & Unemployment Rate (`UNRATE`) — `>= +0.50 pp` real-time trigger
  - **Chauvet–Piger Smoothed US Recession Probability (`RECPROUSM156N`)** — Dynamic-Factor Markov-Switching regime model
  - **Chicago Fed National Activity Index (`CFNAI`, `CFNAIMA3`)** — 85-series composite (`<= -0.70` official recession threshold)
  - **Weekly Jobless Claims (`ICSA`, `IC4WSA`, `CCSA`)** — 4-week MA YoY % surge detector
  - **OECD US Composite Leading Indicator (`OECD_US_CLI`)** — Amplitude-adjusted leading index & 6M momentum
  - **Temporary Help Services Employment (`TEMPHELPS`)** — Early labour-cycle canary (leads broad payrolls by 3–9 months)
  - **Cyclical Demand & Sentiment**: Building Permits (`PERMIT`), Core Capital Goods Orders (`NEWORDER`), UMich Consumer Sentiment (`UMCSENT`), Mfg Weekly Hours (`AWHMAN`)
  - **Bank Lending Standards — Fed SLOOS (`DRTSCILM`)** — Net % of banks tightening C&I loans (leads credit crunches by 2–4 quarters)
  - **NBER "Big Four" Coincident Core**: Real Personal Income ex-Transfers (`W875RX1`), Nonfarm Payrolls (`PAYEMS`), Industrial Production (`INDPRO`), Real Mfg & Trade Sales (`CMRMTSPL`) + Real Retail Sales (`RRSFS`) & Real GDP (`GDPC1`)
- **Pillar 2 — Market-Based Indicators (8 Core Signals)**:
  - **Treasury Yield Curve (`T10Y3M`, `T10Y2Y`, `DGS10` − `DFF`)** + **NY Fed Estrella–Mishkin 12-Month Probit Probability** + trailing 12M peak tracker (captures post-inversion un-inversion risk)
  - **Corporate Credit Spreads**: ICE BofA HY OAS (`BAMLH0A0HYM2`), IG OAS (`BAMLC0A0CM`), CCC & Lower Distress OAS (`BAMLH0A3HYC`), and long-history Moody's Baa–10Y (`BAA10Y`)
  - **Systemic Financial Conditions**: Chicago Fed `NFCI` / `ANFCI` (105 variables) and St. Louis Fed Financial Stress Index `STLFSI4` (18 variables)
  - **Equities, Volatility & Commodities**: S&P 500 52-week drawdown & YoY (`SP500` / `NASDAQCOM`), CBOE VIX (`VIXCLS`), and WTI Crude Oil YoY shock (`DCOILWTICO`)

## On-Demand Manual Update Trigger (4 Ways)

Trigger a fresh update anytime after major releases (NFP, Claims, CPI, FOMC, SLOOS, GDP):

1. **Directly Inside the Dashboard (`↻ Refresh Data` button in header)**:
   - **One-Click Cloud Refresh**: Save a fine-grained GitHub token once in your browser (`Actions: Read and write` scoped only to this repo) and click **Trigger Live Refresh Now** (optionally check *Also email the refreshed weekly briefing*). The page dispatches GitHub Actions, polls live run progress, and hot-reloads `recession_data.json` straight into the page.
   - **Zero-Token Pull Latest Published Data**: Click **Pull Latest Published Data** anytime (even from an emailed offline HTML copy) to fetch the latest committed dataset from GitHub and update all KPIs & charts in place.
2. **Local Interactive Server (`python3 update_dashboard.py --serve`)**:
   - Serves the dashboard on `http://127.0.0.1:8765/` with a live `POST /api/refresh` endpoint auto-detected by the `↻ Refresh Data` modal.
3. **One-Command CLI**:
   ```bash
   # Trigger & watch GitHub Actions remotely
   ./scripts/refresh_now.sh --remote --email --reason "Post-NFP release"

   # Or run locally and push to GitHub
   ./scripts/refresh_now.sh --push --reason "Post-FOMC"
   ```
4. **GitHub Actions UI**: Go to **Actions → Weekly US Recession Indicator Update → Run workflow** (with optional `send_email` toggle and `reason` note).

## Weekly Automation (Monday 08:00 AM HKT)

[`.github/workflows/weekly-update.yml`](.github/workflows/weekly-update.yml) runs automatically every **Monday at 00:00 UTC (08:00 AM Hong Kong Time)** (`0 0 * * 1`). It fetches all live FRED + OECD series, rebuilds the dashboards and inline HTML email digest, publishes a Markdown summary to GitHub Actions, commits/pushes to `main`, deploys to GitHub Pages, and emails the weekly briefing + attached offline dashboard via `scripts/send_email.py`.

To enable automated email delivery from GitHub Actions, add repository secrets under **Settings → Secrets and variables → Actions** (supports either naming convention):
- `GMAIL_USER` *(or `SMTP_USER`)*: Sender Gmail address (e.g., `msmwongai@gmail.com`)
- `GMAIL_APP_PASSWORD` *(or `SMTP_PASS`)*: 16-character Google App Password
- `EMAIL_TO` *(optional)*: Comma-separated recipient emails (defaults to sender)
