"""Synthetic data generator for Inflow.

Simulates two years of marketing and sales data for a fictional UK asset
manager (Harbourlight Investments) that markets funds to financial advisers.

What makes it realistic enough to analyse:
  * UK ISA-season peaks (mid-Jan to 5 April), summer and Christmas dips
  * Each paid channel has adstock (carry-over) and diminishing returns, and
    those effects drive web traffic and fund subscriptions
  * Display and trade press are flighted (on/off weeks) so a marketing mix
    model can tell channels apart
  * Market moves push subscriptions and redemptions around
  * Advisers who recently engaged are more likely to invest, so funnel and
    attribution analysis has real signal

What makes it messy on purpose (so the pipeline's quality checks have work to do):
  * duplicate files and rows, late-arriving files, schema drift
  * negative spend, clicks > impressions, non-GBP spend rows
  * null IDs, orphan email clicks, bot sessions, inconsistent UTM casing
  * duplicate / zero-value transactions, unknown fund codes

The true channel parameters are written to `_ground_truth/ground_truth.json`
so a model built on the gold layer (e.g. Adstock) can be checked against them.

The simulation steps one day at a time with a per-day random seed, so any
given day's data is identical no matter how far ahead you generate. That's
what lets the daily job "deliver" one new day at a time.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
from dataclasses import dataclass, field
from datetime import date, datetime, timedelta, timezone

import numpy as np
import pandas as pd

from inflow.config import ADVISER_SEGMENTS, FUND_CODES, FUNDS, PAID_CHANNELS

# --------------------------------------------------------------------------
# True (hidden) parameters - the "answers" a good MMM should recover
# --------------------------------------------------------------------------
TRUE_PARAMS = {
    # daily geometric adstock decay
    "decay": {"linkedin": 0.80, "google_search": 0.40, "display": 0.70,
              "trade_press": 0.90, "webinars": 0.85, "email": 0.50},
    # saturation half-point (adstocked GBP; for email, adstocked clicks)
    "half_sat": {"linkedin": 5000, "google_search": 1200, "display": 2500,
                 "trade_press": 6000, "webinars": 1500, "email": 60},
    # extra subscriptions per business day at full saturation
    "beta_subs": {"linkedin": 3.0, "google_search": 2.0, "display": 0.8,
                  "trade_press": 1.5, "webinars": 1.8, "email": 1.5},
    "base_subs_per_day": 6.0,
    "base_reds_per_day": 5.0,
    "sub_ticket_log_mean": math.log(35_000),
    "sub_ticket_log_sd": 0.9,
    "red_ticket_log_mean": math.log(30_000),
    "red_ticket_log_sd": 0.9,
    "market_sensitivity": 4.0,
}

BASE_DAILY_SPEND = {"linkedin": 900.0, "google_search": 600.0, "display": 500.0}
TRADE_PRESS_INSERTION = 4000.0
WEBINAR_COST = 2500.0

REGIONS = ["London", "South East", "North West", "Scotland", "Midlands", "Yorkshire",
           "South West", "Wales", "North East", "East of England"]
FIRM_A = ["Ashby", "Brook", "Calder", "Dene", "Elmstead", "Fenwick", "Garth", "Holm",
          "Ivybridge", "Juniper", "Kirkby", "Lark", "Moorside", "Nettleby", "Oakhurst",
          "Pikeford", "Quarrystone", "Rowan", "Sedgefield", "Thornbury", "Valewood", "Wrenfield"]
FIRM_B = ["Wealth", "Financial Planning", "Private Clients", "Advisory", "Partners",
          "Wealth Management", "Financial Services"]
CHANNEL_LABEL = {"linkedin": "LinkedIn", "google_search": "Google Search", "display": "Programmatic Display",
                 "trade_press": "Trade Press", "webinars": "Webinar"}
PLATFORMS = ["PLAT_A", "PLAT_B", "PLAT_C", "PLAT_D"]

UTM_VARIANTS = {
    "linkedin": [("linkedin", "paid_social"), ("LinkedIn", "paid_social"), ("li", "paid_social"),
                 ("linkedin.com", "Paid_Social")],
    "google_search": [("google", "cpc"), ("Google", "cpc"), ("google", "CPC")],
    "display": [("dv360", "display"), ("DV360", "display"), ("programmatic", "display")],
    "trade_press": [("adviser_weekly", "print_qr"), ("fund_review", "print_qr"),
                    ("Adviser_Weekly", "referral")],
    "webinars": [("webinar", "event"), ("Webinar", "event")],
    "email": [("act-on", "email"), ("acton", "email"), ("Act-On", "Email")],
    "organic_search": [("google", "organic"), ("bing", "organic"), ("Google", "organic")],
    "direct": [("(direct)", "(none)")],
    "referral": [("morningstar_sim", "referral"), ("trustnet_sim", "referral"),
                 ("partner_site", "referral")],
}

CONV_RATE = {"email": 0.12, "linkedin": 0.04, "google_search": 0.06, "display": 0.01,
             "trade_press": 0.03, "webinars": 0.25, "organic_search": 0.03,
             "direct": 0.05, "referral": 0.03}


# --------------------------------------------------------------------------
# Helpers
# --------------------------------------------------------------------------
def _h(*parts) -> str:
    return hashlib.md5("|".join(map(str, parts)).encode()).hexdigest()[:16]


def _iso(ts: datetime) -> str:
    return ts.strftime("%Y-%m-%dT%H:%M:%SZ")


def in_isa_season(d: date) -> bool:
    return (d.month == 1 and d.day >= 15) or d.month in (2, 3) or (d.month == 4 and d.day <= 5)


def demand_season(d: date) -> float:
    """Seasonality of adviser demand for funds."""
    if (d.month == 12 and d.day >= 20) or (d.month == 1 and d.day <= 3):
        return 0.35
    if d.month == 3 and d.day >= 10 or (d.month == 4 and d.day <= 5):
        return 1.7  # last-minute ISA rush
    if in_isa_season(d):
        return 1.35
    if d.month == 8:
        return 0.75
    return 1.0


def spend_season(d: date, start: date) -> float:
    """Marketing budget pacing: ramps up ahead of ISA season, grows ~8% a year."""
    growth = 1 + 0.08 * ((d - start).days / 365.0)
    if (d.month == 12 and d.day >= 20) or (d.month == 1 and d.day <= 3):
        s = 0.3
    elif (d.month == 1 and d.day >= 6) or d.month in (2, 3) or (d.month == 4 and d.day <= 5):
        s = 1.5
    elif d.month == 8:
        s = 0.7
    else:
        s = 1.0
    return s * growth


def webinar_day(year: int, month: int) -> date:
    """Second Wednesday of the month."""
    d = date(year, month, 1)
    first_wed = d + timedelta(days=(2 - d.weekday()) % 7)
    return first_wed + timedelta(days=7)


def next_webinar(d: date) -> date:
    """The next webinar on or after d."""
    wd = webinar_day(d.year, d.month)
    if wd >= d:
        return wd
    nm = date(d.year + (d.month == 12), d.month % 12 + 1, 1)
    return webinar_day(nm.year, nm.month)


def saturation(x: float, half: float) -> float:
    return 1.0 - math.exp(-x * math.log(2) / half)


# --------------------------------------------------------------------------
# Simulation state
# --------------------------------------------------------------------------
@dataclass
class Contacts:
    ids: list = field(default_factory=list)
    firm_id: list = field(default_factory=list)
    segment: list = field(default_factory=list)
    region: list = field(default_factory=list)
    engagement: list = field(default_factory=list)
    consent: list = field(default_factory=list)
    created: list = field(default_factory=list)
    cookie: list = field(default_factory=list)
    last_engaged: list = field(default_factory=list)  # day index

    def add(self, cid, firm, seg, reg, eng, created, cookie):
        self.ids.append(cid)
        self.firm_id.append(firm)
        self.segment.append(seg)
        self.region.append(reg)
        self.engagement.append(eng)
        self.consent.append(True)
        self.created.append(created)
        self.cookie.append(cookie)
        self.last_engaged.append(-999)
        return len(self.ids) - 1


class Simulator:
    def __init__(self, start: date, seed: int = 42, n_initial_contacts: int = 1800,
                 n_firms: int = 700, inject_issues: bool = True):
        self.start = start
        self.seed = seed
        self.inject = inject_issues
        rng = np.random.default_rng(seed)
        self.firms = pd.DataFrame({
            "firm_id": [f"F{i:04d}" for i in range(n_firms)],
            "firm_name": [f"{FIRM_A[rng.integers(len(FIRM_A))]} {FIRM_B[rng.integers(len(FIRM_B))]}"
                          for _ in range(n_firms)],
        })
        self.firm_names = dict(zip(self.firms.firm_id, self.firms.firm_name, strict=True))
        self.firm_size = rng.pareto(1.5, n_firms) + 1  # a few big firms, many small
        self.contacts = Contacts()
        self.n_initial = n_initial_contacts
        self.adstock = {c: 0.0 for c in TRUE_PARAMS["decay"]}
        self.index_level = 100.0
        self.returns: list[float] = []
        self.pending_cdc: list[dict] = []
        self.pending_new_from_forms: list[str] = []  # cookies of form-fillers
        self.truth_rows: list[dict] = []

    # ---------------------------------------------------------------- contacts
    def _new_contact(self, rng, day_idx, d, cookie=None):
        n = len(self.contacts.ids)
        cid = f"C{n + 1:06d}"
        firm = self.firms.firm_id.iloc[rng.choice(len(self.firms), p=self.firm_size / self.firm_size.sum())]
        seg = rng.choice(ADVISER_SEGMENTS, p=[0.55, 0.25, 0.10, 0.10])
        reg = rng.choice(REGIONS)
        eng = float(rng.beta(1.5, 4))
        cookie = cookie or _h(self.seed, cid, "primary")
        self.contacts.add(cid, firm, seg, reg, eng, day_idx, cookie)
        self._cdc("I", n, d)
        return n

    def _cdc(self, op, idx, d):
        c = self.contacts
        firm_name = self.firm_names[c.firm_id[idx]]
        self.pending_cdc.append({
            "op": op, "contact_id": c.ids[idx], "firm_id": c.firm_id[idx], "firm_name": firm_name,
            "segment": c.segment[idx], "region": c.region[idx],
            "email_hash": _h(self.seed, c.ids[idx], "email"),
            "consent_email": c.consent[idx],
            "created_at": (self.start + timedelta(days=c.created[idx])).isoformat(),
            "updated_at": _iso(datetime(d.year, d.month, d.day, 6, tzinfo=timezone.utc)
                               + timedelta(seconds=len(self.pending_cdc))),
        })

    # ---------------------------------------------------------------- one day
    def step(self, day_idx: int) -> dict[str, pd.DataFrame]:
        d = self.start + timedelta(days=day_idx)
        rng = np.random.default_rng([self.seed, day_idx])
        out: dict[str, pd.DataFrame] = {}
        is_bday = d.weekday() < 5
        weekend_mult = 1.0 if is_bday else 0.4

        # --- contacts: initial load, form-fill conversions, organic growth, changes
        if day_idx == 0:
            for _ in range(self.n_initial):
                self._new_contact(rng, -int(rng.integers(30, 1500)), d)
            # created dates for the initial book are in the past
        for ck in self.pending_new_from_forms:
            self._new_contact(rng, day_idx, d, cookie=ck)
        self.pending_new_from_forms = []
        for _ in range(rng.poisson(1.2 * demand_season(d) * weekend_mult)):
            self._new_contact(rng, day_idx, d)
        n = len(self.contacts.ids)
        for idx in rng.choice(n, size=rng.binomial(n, 0.0004), replace=False):  # firm moves
            self.contacts.firm_id[idx] = self.firms.firm_id.iloc[rng.integers(len(self.firms))]
            self._cdc("U", idx, d)
        for idx in rng.choice(n, size=rng.binomial(n, 0.0001), replace=False):  # promotions
            if self.contacts.segment[idx] == "Paraplanner":
                self.contacts.segment[idx] = "IFA"
                self._cdc("U", idx, d)

        # --- paid media spend
        week = (d - self.start).days // 7
        q = (d.month - 1) // 3 + 1
        s = spend_season(d, self.start)
        spend = {c: 0.0 for c in PAID_CHANNELS}
        ads_rows = []

        def campaign(ch, i):
            fund = FUND_CODES[(q + d.year + i) % 4]
            tag = "ISA" if in_isa_season(d) and ch in ("linkedin", "google_search") else fund
            return f"{ch[:2].upper()}_{d.year}Q{q}_{tag}", fund

        for i, ch in enumerate(["linkedin", "google_search", "display"]):
            if ch == "display" and week % 5 >= 3:
                continue  # display runs 3 weeks on, 2 off
            sp = BASE_DAILY_SPEND[ch] * s * float(rng.lognormal(0, 0.12)) * (1.0 if is_bday else 0.6)
            spend[ch] = sp
            if ch == "linkedin":
                impr = int(sp / 32 * 1000)
                clicks = int(rng.binomial(impr, 0.0055))
            elif ch == "google_search":
                clicks = int(rng.poisson(sp / 2.4))
                impr = int(clicks / 0.045)
            else:
                impr = int(sp / 3.5 * 1000)
                clicks = int(rng.binomial(impr, 0.0012))
            cid, fund = campaign(ch, i)
            ads_rows.append((ch, cid, fund, sp, impr, clicks))
        if d.weekday() == 3 and (in_isa_season(d) or week % 4 != 3):
            sp = TRADE_PRESS_INSERTION * float(rng.lognormal(0, 0.05))
            spend["trade_press"] = sp
            cid, fund = campaign("trade_press", 3)
            ads_rows.append(("trade_press", cid, fund, sp, 38000, int(rng.poisson(60))))
        wd = next_webinar(d)
        if 0 <= (wd - d).days < 7:  # webinar budget spread over the week running up to it
            sp = WEBINAR_COST / 7
            spend["webinars"] = sp
            ads_rows.append(("webinars", f"WE_{wd.isoformat()}", FUND_CODES[wd.month % 4], sp, 0, 0))

        out["ads_daily"] = pd.DataFrame([{
            "date": d.isoformat(), "channel": ch, "campaign_id": cid,
            "campaign_name": f"{CHANNEL_LABEL[ch]} - {FUNDS[f]}", "fund_focus": f,
            "spend": round(sp, 2), "impressions": im, "clicks": cl,
        } for ch, cid, f, sp, im, cl in ads_rows])

        # --- email
        email_rows, camp_rows = [], []
        c = self.contacts
        sends_today = []
        christmas = (d.month == 12 and d.day >= 20) or (d.month == 1 and d.day <= 3)
        if not christmas:
            if d.weekday() == 1:
                sends_today.append(("newsletter", "Weekly Market View", None, 1.0))
            if d.weekday() == 3 and week % 2 == 0:
                f = FUND_CODES[week // 2 % 4]
                sends_today.append(("fund_spotlight", f"Fund Spotlight: {FUNDS[f]}", f, 1.1))
            if d.weekday() == 3 and d.month == 3:
                sends_today.append(("isa_deadline", "ISA deadline: client checklist", "HLUEI", 1.25))
            if (wd - d).days == 12:
                sends_today.append(("webinar_invite", f"Webinar invite {wd:%d %B}", None, 1.15))
        eng = np.array(c.engagement)
        consent = np.array(c.consent)
        created = np.array(c.created)
        email_clicks_today = 0
        for k, (ctype, subject, fund, mult) in enumerate(sends_today):
            camp_id = f"EM{d:%Y%m%d}{k}"
            send_ts = datetime(d.year, d.month, d.day, 7, 30, tzinfo=timezone.utc)
            audience = np.where(consent & (created <= day_idx))[0]
            if ctype == "fund_spotlight":
                seg = np.array(c.segment)
                audience = audience[np.isin(seg[audience], ["IFA", "Wealth Manager"])]
            camp_rows.append({"campaign_id": camp_id, "campaign_type": ctype, "subject": subject,
                              "fund_focus": fund or "", "send_ts": _iso(send_ts),
                              "audience_size": len(audience)})
            e = eng[audience]
            bounced = rng.random(len(audience)) < 0.012
            opened = (~bounced) & (rng.random(len(audience)) < np.clip(0.08 + 0.6 * e * mult, 0, 0.9))
            clicked = opened & (rng.random(len(audience)) < np.clip(0.06 + 0.35 * e * mult, 0, 0.8))
            unsub = (~bounced) & (rng.random(len(audience)) < 0.0015)
            mins = rng.exponential(240, len(audience))
            for j, idx in enumerate(audience):
                cid = c.ids[idx]
                email_rows.append(("sent", camp_id, cid, send_ts, None))
                if bounced[j]:
                    email_rows.append(("bounce", camp_id, cid, send_ts + timedelta(minutes=2), None))
                    continue
                if opened[j]:
                    ts = send_ts + timedelta(minutes=float(mins[j]))
                    email_rows.append(("open", camp_id, cid, ts, None))
                    if clicked[j]:
                        ck = c.cookie[idx] if rng.random() > 0.15 else _h(self.seed, cid, "mobile")
                        email_rows.append(("click", camp_id, cid, ts + timedelta(minutes=1), ck))
                        c.last_engaged[idx] = day_idx
                        email_clicks_today += 1
                if unsub[j]:
                    unsub_ts = send_ts + timedelta(minutes=float(mins[j]) + 3)
                    email_rows.append(("unsubscribe", camp_id, cid, unsub_ts, None))
                    c.consent[idx] = False
                    self._cdc("U", idx, d)
        out["email_campaigns"] = pd.DataFrame(camp_rows, columns=[
            "campaign_id", "campaign_type", "subject", "fund_focus", "send_ts", "audience_size"])
        out["email_events"] = pd.DataFrame([{
            "eventId": _h(self.seed, et, cmp, cid, ts), "campaignId": cmp, "contactId": cid,
            "eventType": et, "eventTimestamp": _iso(ts), "cookieId": ck,
            "linkUrl": "https://harbourlight.example/funds" if et == "click" else None,
        } for et, cmp, cid, ts, ck in email_rows], columns=[
            "eventId", "campaignId", "contactId", "eventType", "eventTimestamp", "cookieId", "linkUrl"])

        # --- adstock + saturation (drives web halo and subscriptions)
        sat = {}
        for ch in PAID_CHANNELS:
            self.adstock[ch] = spend[ch] + TRUE_PARAMS["decay"][ch] * self.adstock[ch]
            sat[ch] = saturation(self.adstock[ch], TRUE_PARAMS["half_sat"][ch])
        self.adstock["email"] = email_clicks_today + TRUE_PARAMS["decay"]["email"] * self.adstock["email"]
        sat["email"] = saturation(self.adstock["email"], TRUE_PARAMS["half_sat"]["email"])

        # --- web sessions
        ws = demand_season(d) * weekend_mult
        n_sess = {
            "organic_search": rng.poisson(110 * ws * (1 + 0.2 * sat["linkedin"] + 0.15 * sat["trade_press"])),
            "direct": rng.poisson(55 * ws * (1 + 0.15 * sat["trade_press"])),
            "referral": rng.poisson(20 * ws),
            "trade_press": rng.poisson(35 * sat["trade_press"]),
            "webinars": rng.poisson(90 * sat["webinars"]),
        }
        clicks_by_ch = {r[0]: r[5] for r in ads_rows}
        for ch, rate in (("linkedin", 0.85), ("google_search", 0.9), ("display", 0.7)):
            n_sess[ch] = rng.binomial(clicks_by_ch.get(ch, 0), rate)
        email_clicks = out["email_events"][out["email_events"].eventType == "click"]

        sess_rows, conv_rows = [], []
        active_idx = np.where(created <= day_idx)[0]
        w = eng[active_idx] + 0.05
        w = w / w.sum()

        def add_session(ch, cookie, ts, contact_idx=None):
            sid = _h(self.seed, "s", day_idx, len(sess_rows))
            src, med = UTM_VARIANTS[ch][rng.integers(len(UTM_VARIANTS[ch]))]
            pv = int(rng.geometric(0.35))
            dur = int(rng.exponential(140) * pv / 2)
            sess_rows.append({
                "sessionId": sid, "cookieId": cookie, "startedAt": _iso(ts),
                "trafficSource": {"source": src, "medium": med,
                                  "campaign": "" if ch in ("organic_search", "direct", "referral") else ch},
                "device": {"category": rng.choice(["desktop", "mobile", "tablet"], p=[0.7, 0.25, 0.05]),
                           "userAgent": "Mozilla/5.0"},
                "landingPage": rng.choice(["/funds", "/insights", "/webinars", "/literature", "/"]),
                "pageviews": pv, "durationSeconds": dur,
            })
            p = CONV_RATE[ch] * (1.6 if in_isa_season(d) else 1.0)
            if rng.random() < p:
                if ch == "webinars":
                    ctype = "webinar_registration"
                else:
                    ctype = rng.choice(["factsheet_download", "kid_download", "contact_form"], p=[0.55, 0.35, 0.10])
                conv_rows.append({"conversionId": _h(self.seed, "cv", sid), "sessionId": sid,
                                  "convertedAt": _iso(ts + timedelta(seconds=min(dur, 1800))),
                                  "conversionType": ctype, "fundCode": FUND_CODES[rng.integers(4)]})
                if contact_idx is not None:
                    self.contacts.last_engaged[contact_idx] = day_idx
                elif ctype == "contact_form":
                    self.pending_new_from_forms.append(cookie)

        for _, r in email_clicks.iterrows():
            if rng.random() < 0.9:
                idx = int(r.contactId[1:]) - 1
                add_session("email", r.cookieId, datetime.fromisoformat(r.eventTimestamp.replace("Z", "+00:00")), idx)
        day_start = datetime(d.year, d.month, d.day, tzinfo=timezone.utc)
        for ch, k in n_sess.items():
            for _ in range(int(k)):
                ts = day_start + timedelta(minutes=float(np.clip(rng.normal(780, 200), 0, 1439)))
                if len(active_idx) and rng.random() < 0.25:  # a known adviser on their usual device
                    idx = int(rng.choice(active_idx, p=w))
                    add_session(ch, c.cookie[idx], ts, idx)
                else:
                    add_session(ch, _h(self.seed, "anon", day_idx, ch, _), ts)
        out["web_sessions"] = pd.DataFrame(sess_rows)
        out["web_conversions"] = pd.DataFrame(conv_rows, columns=[
            "conversionId", "sessionId", "convertedAt", "conversionType", "fundCode"])

        # --- market + transactions (business days only)
        tx_rows, mkt_rows = [], []
        if is_bday:
            r = float(rng.normal(0.00025, 0.009))
            if date(2025, 4, 2) <= d <= date(2025, 4, 9):
                r -= 0.015  # a sharp sell-off so the market control has something to explain
            self.returns.append(r)
            self.index_level *= math.exp(r)
            mkt_rows.append({"date": d.isoformat(), "index_level": round(self.index_level, 4)})
            trailing = sum(self.returns[-20:])
            mkt_mult = math.exp(TRUE_PARAMS["market_sensitivity"] * trailing)
            mkt_mult = min(max(mkt_mult, 0.5), 1.8)

            paid_lift = {ch: TRUE_PARAMS["beta_subs"][ch] * sat[ch] for ch in sat}
            base = TRUE_PARAMS["base_subs_per_day"] * demand_season(d) * mkt_mult
            lam = base + sum(paid_lift.values())
            n_subs = rng.poisson(lam)
            n_reds = rng.poisson(TRUE_PARAMS["base_reds_per_day"] / mkt_mult ** 0.5)
            le = np.array(c.last_engaged)[active_idx]
            winv = 1 + 20 * np.exp(-(day_idx - le) / 14.0)
            winv = winv / winv.sum()
            fund_p = np.array([0.4, 0.15, 0.3, 0.15]) if in_isa_season(d) else np.array([0.3, 0.25, 0.25, 0.2])
            for kind, k, mu, sd in (("SUB", n_subs, "sub_ticket_log_mean", "sub_ticket_log_sd"),
                                    ("RED", n_reds, "red_ticket_log_mean", "red_ticket_log_sd")):
                for i in range(k):
                    idx = int(rng.choice(active_idx, p=winv if kind == "SUB" else None))
                    tx_rows.append({
                        "tx_id": f"T{d:%Y%m%d}{kind[0]}{i:04d}", "trade_date": d.isoformat(),
                        "contact_id": c.ids[idx], "firm_id": c.firm_id[idx],
                        "fund_code": FUND_CODES[rng.choice(4, p=fund_p)], "tx_type": kind,
                        "amount_gbp": round(float(rng.lognormal(TRUE_PARAMS[mu], TRUE_PARAMS[sd])), 2),
                        "platform": PLATFORMS[rng.integers(4)],
                    })
            mean_ticket = math.exp(TRUE_PARAMS["sub_ticket_log_mean"] + TRUE_PARAMS["sub_ticket_log_sd"] ** 2 / 2)
            self.truth_rows.append({"date": d.isoformat(), "base_subs": base,
                                    **{f"spend_{k}": spend.get(k, 0.0) for k in PAID_CHANNELS},
                                    **{f"lift_subs_{k}": v for k, v in paid_lift.items()},
                                    **{f"lift_gbp_{k}": v * mean_ticket for k, v in paid_lift.items()}})
        else:
            self.truth_rows.append({"date": d.isoformat(), "base_subs": 0.0,
                                    **{f"spend_{k}": spend.get(k, 0.0) for k in PAID_CHANNELS}})
        out["transactions"] = pd.DataFrame(tx_rows, columns=[
            "tx_id", "trade_date", "contact_id", "firm_id", "fund_code", "tx_type", "amount_gbp", "platform"])
        out["market_index"] = pd.DataFrame(mkt_rows, columns=["date", "index_level"])

        out["contacts_cdc"] = pd.DataFrame(self.pending_cdc, columns=[
            "op", "contact_id", "firm_id", "firm_name", "segment", "region", "email_hash",
            "consent_email", "created_at", "updated_at"])
        self.pending_cdc = []
        return out

    # ---------------------------------------------------------------- truth
    def ground_truth(self) -> dict:
        t = pd.DataFrame(self.truth_rows).fillna(0)
        summary = {}
        for ch in PAID_CHANNELS:
            sp = float(t[f"spend_{ch}"].sum())
            gbp = float(t.get(f"lift_gbp_{ch}", pd.Series([0])).sum())
            summary[ch] = {"total_spend_gbp": round(sp, 2),
                           "expected_incremental_subscriptions_gbp": round(gbp, 2),
                           "true_inflow_roi": round(gbp / sp, 2) if sp else None}
        summary["email"] = {"expected_incremental_subscriptions_gbp":
                            round(float(t.get("lift_gbp_email", pd.Series([0])).sum()), 2)}
        return {"note": "Hidden parameters used to simulate the data. Do not feed into models; "
                        "use only to check what a model recovers.",
                "params": TRUE_PARAMS, "channel_summary": summary,
                "period": [t.date.min(), t.date.max()]}


# --------------------------------------------------------------------------
# Deliberate data-quality problems
# --------------------------------------------------------------------------
def inject_issues(src: str, df: pd.DataFrame, d: date, rng: np.random.Generator) -> pd.DataFrame:
    if df.empty:
        return df
    df = df.copy()
    n = len(df)

    def pick(rate):
        return rng.random(n) < rate

    if src == "ads_daily":
        if d >= date(2026, 3, 2):  # schema drift: currency column appears
            df["currency"] = np.where(pick(0.02), "EUR", "GBP")
        m = pick(0.01)
        df.loc[m, "spend"] = -df.loc[m, "spend"]
        m = pick(0.01)
        df.loc[m, "clicks"] = df.loc[m, "impressions"] + 50
    elif src == "email_events":
        m = pick(0.002)
        df.loc[m, "contactId"] = None
        dup = df[pick(0.005)]
        orphan = df[df.eventType == "click"].head(1).copy() if rng.random() < 0.3 else df.iloc[0:0]
        if len(orphan):
            orphan["campaignId"] = "EM_UNKNOWN"
            orphan["eventId"] = _h("orphan", d)
        df = pd.concat([df, dup, orphan], ignore_index=True)
    elif src == "web_sessions":
        bots = df.sample(n=max(1, int(n * 0.015)), random_state=int(rng.integers(1e9))).copy()
        bots["sessionId"] = [_h("bot", d, i) for i in range(len(bots))]
        bots["pageviews"] = rng.integers(60, 400, len(bots))
        bots["durationSeconds"] = 0
        bots["device"] = [{"category": "desktop", "userAgent": "Mozilla/5.0 (compatible; SimBot/2.1)"}] * len(bots)
        df = pd.concat([df, bots], ignore_index=True)
    elif src == "transactions":
        dup = df[pick(0.003)]
        m = pick(0.001)
        df.loc[m, "amount_gbp"] = 0.0
        m = pick(0.0005)
        df.loc[m, "fund_code"] = "XXXXX"
        df = pd.concat([df, dup], ignore_index=True)
    return df


# --------------------------------------------------------------------------
# Writing to the landing zone
# --------------------------------------------------------------------------
def _write(df: pd.DataFrame, path: str, fmt: str):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    if fmt == "csv":
        df.to_csv(path, index=False)
    else:
        df.to_json(path, orient="records", lines=True, date_format="iso")


def generate(out_dir: str, start: date, end: date, write_from: date | None = None,
             seed: int = 42, inject: bool = True, n_initial_contacts: int = 1800,
             verbose: bool = True) -> dict:
    """Simulate start..end and write daily files for days >= write_from."""
    from inflow.config import SOURCES

    write_from = write_from or start
    sim = Simulator(start, seed=seed, n_initial_contacts=n_initial_contacts, inject_issues=inject)
    n_days = (end - start).days + 1
    counts: dict[str, int] = {s: 0 for s in SOURCES}
    for i in range(n_days):
        d = start + timedelta(days=i)
        frames = sim.step(i)
        if d < write_from:
            continue
        rng = np.random.default_rng([seed, i, 7])
        for src, fmt in SOURCES.items():
            df = frames[src]
            if df.empty:
                continue
            if inject:
                df = inject_issues(src, df, d, rng)
            folder_day = d
            if inject and src == "ads_daily" and rng.random() < 0.02:
                folder_day = d + timedelta(days=2)  # late-arriving file
            path = os.path.join(out_dir, src, folder_day.isoformat(), f"{src}_{d.isoformat()}.{fmt}")
            _write(df, path, fmt)
            counts[src] += len(df)
            if inject and src == "ads_daily" and rng.random() < 0.02:  # vendor re-sends the file
                _write(df, path.replace(f".{fmt}", f"_resend.{fmt}"), fmt)
                counts[src] += len(df)
        if verbose and (i % 90 == 0 or i == n_days - 1):
            print(f"  simulated {d} ({i + 1}/{n_days} days)")
    gt_dir = os.path.join(out_dir, "_ground_truth")
    os.makedirs(gt_dir, exist_ok=True)
    with open(os.path.join(gt_dir, "ground_truth.json"), "w") as f:
        json.dump(sim.ground_truth(), f, indent=2)
    pd.DataFrame(sim.truth_rows).to_csv(os.path.join(gt_dir, "daily_truth.csv"), index=False)
    return counts
