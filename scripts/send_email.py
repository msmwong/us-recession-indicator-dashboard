#!/usr/bin/env python3
"""
Zero-dependency SMTP email sender for Weekly US Recession Indicator Monitor.

Supports BOTH secret naming conventions (matching us-global-inflation-dashboard
and us-labour-market-dashboard):
  - GMAIL_USER / GMAIL_APP_PASSWORD  (or SMTP_USER / SMTP_PASS)
  - EMAIL_TO                         (comma-separated recipients; defaults to sender)
  - SMTP_HOST                        (default: smtp.gmail.com)
  - SMTP_PORT                        (default: 465 SSL; also supports 587 STARTTLS)
  - EMAIL_FROM                       (optional display/from address)
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import smtplib
import ssl
import sys
from email.mime.application import MIMEApplication
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path
from typing import Any, Dict


DEFAULT_DASHBOARD_URL = "https://msmwong.github.io/us-recession-indicator-dashboard/"


def build_plain_summary(dataset: Dict[str, Any], subject: str, dashboard_url: str, attach_name: str) -> str:
    m = dataset.get("meta", {})
    c = dataset.get("composite", {})
    lines = [
        subject,
        f"Refreshed: {m.get('generated_at_hkt', m.get('generated_at_utc', ''))}",
        f"Live Interactive Dashboard: {dashboard_url}",
        "",
        f"Composite Recession Risk: {c.get('overall_score', 0):.1f}/100 ({c.get('overall_regime', {}).get('label', 'N/A')})",
        f"  - Economic Pillar: {c.get('econ_score', 0):.1f}/100 ({c.get('econ_regime', {}).get('label', 'N/A')}) "
        f"[{c.get('econ_red', 0)} Alert / {c.get('econ_amber', 0)} Caution / {c.get('econ_green', 0)} Clear]",
        f"  - Market Pillar:   {c.get('market_score', 0):.1f}/100 ({c.get('market_regime', {}).get('label', 'N/A')}) "
        f"[{c.get('market_red', 0)} Alert / {c.get('market_amber', 0)} Caution / {c.get('market_green', 0)} Clear]",
        "",
        "Indicator Scorecard:",
    ]
    for row in dataset.get("scorecard", []):
        lines.append(
            f"- [{row.get('pillar', '')}] {row.get('label', '')} ({row.get('date', '—')}): "
            f"{row.get('display_val', '—')} | {row.get('signal', {}).get('label', 'N/A')} | {row.get('detail', '')}"
        )
    if attach_name:
        lines.append(f"\nAttached: {attach_name} (self-contained offline interactive HTML dashboard)")
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description="Send weekly US recession indicator dashboard email via SMTP.")
    parser.add_argument("--data-json", default="data/recession_data.json", help="Path to recession_data.json")
    parser.add_argument("--email-html", default="data/weekly_email.html", help="Path to inline HTML email body")
    parser.add_argument(
        "--attach",
        default="us_recession_indicator_dashboard.html",
        help="Optional HTML dashboard attachment",
    )
    parser.add_argument("--no-attach", action="store_true", help="Omit HTML attachment")
    parser.add_argument("--to", default="", help="Override recipient email(s), comma-separated")
    parser.add_argument("--dry-run", action="store_true", help="Build email and print summary without sending")
    parser.add_argument("--require-creds", action="store_true", help="Exit non-zero if SMTP credentials are missing")
    parser.add_argument(
        "--skip-if-unconfigured",
        action="store_true",
        help="Exit 0 cleanly if SMTP credentials are missing (default behavior unless --require-creds is set)",
    )
    args = parser.parse_args()

    smtp_user = (os.environ.get("GMAIL_USER", "") or os.environ.get("SMTP_USER", "")).strip()
    smtp_pass = (os.environ.get("GMAIL_APP_PASSWORD", "") or os.environ.get("SMTP_PASS", "")).strip()
    smtp_host = (os.environ.get("SMTP_HOST", "") or "smtp.gmail.com").strip()
    smtp_port = int((os.environ.get("SMTP_PORT", "") or "465").strip())
    email_from = (os.environ.get("EMAIL_FROM", "") or smtp_user).strip()
    dashboard_url = (os.environ.get("DASHBOARD_URL", "") or DEFAULT_DASHBOARD_URL).strip()
    recipients_raw = (args.to or os.environ.get("EMAIL_TO", "") or smtp_user or "msmwongai@gmail.com").strip()
    recipients = [r.strip() for r in recipients_raw.split(",") if r.strip()]

    email_html_path = Path(args.email_html)
    if not email_html_path.exists():
        print(f"[ERR] Missing email HTML file: {email_html_path}. Run update_dashboard.py first.", file=sys.stderr)
        return 1
    html_body = email_html_path.read_text(encoding="utf-8")

    hkt_date = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=8)).strftime("%Y-%m-%d")
    subject = f"Weekly US Recession Indicator Monitor — {hkt_date}"
    dataset: Dict[str, Any] = {}
    data_path = Path(args.data_json)
    if data_path.exists():
        try:
            dataset = json.loads(data_path.read_text(encoding="utf-8"))
            c = dataset.get("composite", {})
            ov = c.get("overall_score")
            ec = c.get("econ_score")
            mk = c.get("market_score")
            reg = c.get("overall_regime", {}).get("label", "")
            if ov is not None and ec is not None and mk is not None:
                subject = (
                    f"Weekly US Recession Monitor ({hkt_date}) — "
                    f"Risk {ov:.0f}/100 ({reg}) · Econ {ec:.0f} / Mkt {mk:.0f}"
                )
        except Exception:
            pass

    attach_path = None if (args.no_attach or not args.attach) else Path(args.attach)
    attach_name = attach_path.name if (attach_path and attach_path.exists()) else ""
    plain_fallback = build_plain_summary(dataset, subject, dashboard_url, attach_name)

    msg = MIMEMultipart("mixed")
    msg["Subject"] = subject
    msg["From"] = f"US Recession Monitor <{email_from or 'noreply@example.com'}>"
    msg["To"] = ", ".join(recipients)

    alt = MIMEMultipart("alternative")
    alt.attach(MIMEText(plain_fallback, "plain", "utf-8"))
    alt.attach(MIMEText(html_body, "html", "utf-8"))
    msg.attach(alt)

    if attach_path and attach_path.exists():
        part = MIMEApplication(attach_path.read_bytes(), Name=attach_path.name)
        part["Content-Disposition"] = f'attachment; filename="{attach_path.name}"'
        msg.attach(part)

    raw_bytes = msg.as_bytes()

    if args.dry_run:
        print(f"[dry-run] Subject:    {subject}")
        print(f"[dry-run] From:       {msg['From']}")
        print(f"[dry-run] To:         {msg['To']}")
        print(f"[dry-run] SMTP:       {smtp_host}:{smtp_port}")
        print(f"[dry-run] Attachment: {attach_name or 'none'}")
        print(f"[dry-run] Total size: {len(raw_bytes):,} bytes")
        return 0

    if not smtp_user or not smtp_pass:
        notice = (
            "[SKIP] Email not sent: GMAIL_USER/GMAIL_APP_PASSWORD (or SMTP_USER/SMTP_PASS) secrets are not configured.\n"
            "       To enable automated Monday 08:00 HKT emails from GitHub Actions, add repository secrets:\n"
            "         - GMAIL_USER (or SMTP_USER): e.g. msmwongai@gmail.com\n"
            "         - GMAIL_APP_PASSWORD (or SMTP_PASS): 16-character Google App Password\n"
            "         - EMAIL_TO (optional; defaults to sender)"
        )
        print(notice)
        return 1 if args.require_creds else 0

    context = ssl.create_default_context()
    if smtp_port == 465:
        with smtplib.SMTP_SSL(smtp_host, smtp_port, context=context, timeout=30) as server:
            server.login(smtp_user, smtp_pass)
            server.sendmail(email_from or smtp_user, recipients, raw_bytes)
    else:
        with smtplib.SMTP(smtp_host, smtp_port, timeout=30) as server:
            server.ehlo()
            server.starttls(context=context)
            server.ehlo()
            server.login(smtp_user, smtp_pass)
            server.sendmail(email_from or smtp_user, recipients, raw_bytes)

    print(f"[OK] Sent weekly US recession monitor email to {', '.join(recipients)} ({len(raw_bytes):,} bytes)")
    print(f"     Subject: {subject}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
