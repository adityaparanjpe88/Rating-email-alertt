

import html
import re
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText

import pandas as pd
from google.cloud import bigquery
from airflow.models import Variable

# ── Config ────────────────────────────────────────────────────────────────
PROJECT_ID = "shopify-pubsub-project"
STAGING_TABLE = f"`{PROJECT_ID}.Amazon_Market_Sizing.Rating_Monitoring_Staging`"
STAGING_LOCATION = "US"

CATEGORY_TABLE = f"`{PROJECT_ID}.Product_SKU_Mapping.Master_SKU_mapping`"
CATEGORY_LOCATION = "asia-south1"   # Master_SKU_mapping's dataset lives here, not US

TREND_WEEKS = 5   # current week + this many prior weeks, for the sparkline + "weeks rising" streak

# Alert thresholds — tune these as the business rule evolves.
LOW_RATING_THRESHOLD        = 4.0   # any rating below this is flagged
RATING_DROP_THRESHOLD       = 0.2   # e.g. 4.5 -> 4.3
COUNT_PCT_CHANGE_THRESHOLD  = 3.0   # bad-review count must RISE by at least this % to flag the row

# Severity buckets — ALL flagged rows above still appear in the email no
# matter what; this only marks which ones crossed into "serious enough to
# scrape reviews for" (that scrape + AI summary is a later leg, not built
# yet). Bucketed by how many 1-3 star ratings the product already had last
# week, since the same raw jump means very different things for a small vs.
# a big product. (low, high, min_delta_to_be_severe) — high is exclusive,
# except the last bucket.
#
# Separate per platform, and re-derived from real history (2026-11-18):
# Flipkart's bad-review counts run roughly 7-10x bigger than Amazon's at
# every percentile, so one shared bucket set either does nothing on
# Flipkart (everything already past 500) or over-fires on Amazon. Bucket
# edges are each platform's own size terciles (NTILE(3) on last week's
# bad-review count); min_delta is that group's real 75th-percentile
# weekly jump, rounded — i.e. "a jump this big only happens in the top
# quarter of weeks for a product this size on this platform." (Started
# at the 90th percentile, but that made HIGH_SEVERITY_STREAK_MIN
# consecutive weeks of breaking the bar so rare — roughly a 1-in-1,000
# shot per product — that it never once happened across the full real
# history; 75th keeps it "unusually big" without making a 3-week streak
# nearly impossible to ever see.)
SEVERITY_BUCKETS_BY_PLATFORM = {
    "Amazon": [
        (0, 270, 6),              # small  (~7-270 prev. bad reviews): +6 or more
        (270, 590, 9),            # medium (~270-590): +9 or more
        (590, float("inf"), 30),  # large  (590+): +30 or more
    ],
    "Flipkart": [
        (0, 2100, 12),              # small  (~340-2,100 prev. bad reviews): +12 or more
        (2100, 4800, 20),           # medium (~2,100-4,800): +20 or more
        (4800, float("inf"), 290),  # large  (4,800+): +290 or more
    ],
}

# HIGH SEVERITY means a SUSTAINED problem: the weekly rise itself
# crossed the product's severity bucket bar (above) for this many weeks
# in a row, back to back — not just one bad week. A single week
# breaking the bar on its own is NOT high severity (that would make
# "high severity" read as a one-off spike instead of a real trend); it
# only shows as a red dot on that week's trend graph, nothing more.
HIGH_SEVERITY_STREAK_MIN = 3


def severity_threshold(previous_low_star_ratings, platform):
    """The min delta to count as 'severe' for this product's bucket ON
    THIS PLATFORM, or None if it's below every bucket's floor (too small
    a base to judge) or the platform isn't one we have buckets for."""
    if pd.isna(previous_low_star_ratings):
        return None
    buckets = SEVERITY_BUCKETS_BY_PLATFORM.get(platform)
    if buckets is None:
        return None
    for low, high, min_delta in buckets:
        if low <= previous_low_star_ratings < high:
            return min_delta
    return None

# Email configuration — same pattern as the existing PHD/AMZ mailer.
SENDER_EMAIL    = "cloud@discoverpilgrim.com"
RECIPIENT_EMAIL = (
    "anas.shaikh@discoverpilgrim.com,amrutha.renganathan@discoverpilgrim.com,"
    "minu@discoverpilgrim.com,konark.gaur@discoverpilgrim.com,"
    "pooja.vadia@discoverpilgrim.com,sanha.manocha@discoverpilgrim.com,"
    "prashant.bhanushali@discoverpilgrim.com,swati.sachdeva@discoverpilgrim.com"
)   # comma-separated
CC_EMAIL        = ""


def get_bq_client(project_id: str = PROJECT_ID) -> bigquery.Client:
    """BigQuery client via Application Default Credentials (the Composer
    environment's service account)."""
    return bigquery.Client(project=project_id)


def load_latest_staging_rows(client: bigquery.Client) -> pd.DataFrame:
    """Two fixed calendar weeks (Mon-Sun), not each product's own latest
    row: 'current' = the ISO week of MAX(extraction_date) across the whole
    staging table, 'previous' = the calendar week immediately before
    that — same for every product. A product not scraped in the current
    week simply doesn't appear here (rather than resurfacing a stale
    week mislabeled as "current"); a product not scraped in the exact
    previous week gets NULL previous_* values, same treatment as a
    brand-new product. rating_diff / total_ratings_pct_change /
    low_star_pct_change are recomputed here from that strict pairing —
    the staging table's own previous_* columns are shift(1) against
    whatever a product's prior existing row was, which isn't necessarily
    this exact previous calendar week if that product has a scrape gap."""
    sql = f"""
        WITH bounds AS (
          SELECT DATE_TRUNC(MAX(DATE(extraction_date)), WEEK(MONDAY)) AS current_week
          FROM {STAGING_TABLE}
        ),
        current_rows AS (
          SELECT s.*
          FROM {STAGING_TABLE} s, bounds
          WHERE DATE_TRUNC(DATE(s.extraction_date), WEEK(MONDAY)) = bounds.current_week
        ),
        previous_rows AS (
          SELECT s.platform, s.product_title,
                 s.current_rating            AS prev_rating,
                 s.current_total_ratings     AS prev_total_ratings,
                 s.current_low_star_ratings  AS prev_low_star_ratings
          FROM {STAGING_TABLE} s, bounds
          WHERE DATE_TRUNC(DATE(s.extraction_date), WEEK(MONDAY))
                = DATE_SUB(bounds.current_week, INTERVAL 1 WEEK)
        )
        SELECT
          c.platform, c.product_title, c.product_url, c.extraction_date,
          c.current_rating, c.current_total_ratings, c.current_low_star_ratings,
          DATE_SUB(DATE_TRUNC(DATE(c.extraction_date), WEEK(MONDAY)), INTERVAL 1 WEEK) AS previous_extraction_date,
          p.prev_rating           AS previous_rating,
          p.prev_total_ratings    AS previous_total_ratings,
          p.prev_low_star_ratings AS previous_low_star_ratings,
          c.current_rating - p.prev_rating AS rating_diff,
          SAFE_DIVIDE(c.current_total_ratings - p.prev_total_ratings, p.prev_total_ratings) * 100 AS total_ratings_pct_change,
          SAFE_DIVIDE(c.current_low_star_ratings - p.prev_low_star_ratings, p.prev_low_star_ratings) * 100 AS low_star_pct_change
        FROM current_rows c
        LEFT JOIN previous_rows p USING (platform, product_title)
    """
    return client.query(sql, location=STAGING_LOCATION).to_dataframe()


def load_trend_history(client: bigquery.Client, weeks: int = TREND_WEEKS) -> pd.DataFrame:
    """One row per (platform, product_title, week_start) for the most
    recent `weeks` calendar weeks — raw material for the sparkline and
    the 'rising N weeks in a row' streak, both computed in pandas from
    this in compute_trend_stats()."""
    sql = f"""
        WITH bounds AS (
          SELECT DATE_TRUNC(MAX(DATE(extraction_date)), WEEK(MONDAY)) AS current_week
          FROM {STAGING_TABLE}
        )
        SELECT platform, product_title,
               DATE_TRUNC(DATE(extraction_date), WEEK(MONDAY)) AS week_start,
               current_low_star_ratings
        FROM {STAGING_TABLE}, bounds
        WHERE DATE_TRUNC(DATE(extraction_date), WEEK(MONDAY))
              BETWEEN DATE_SUB(bounds.current_week, INTERVAL {weeks - 1} WEEK) AND bounds.current_week
    """
    return client.query(sql, location=STAGING_LOCATION).to_dataframe()


def load_category_map(client: bigquery.Client) -> pd.DataFrame:
    """Main_Category per (platform, product_title), picked as whichever
    non-blank category shows up most often for that product in the SKU
    mapping table (a product has one mapping row per SKU/variant, and
    those occasionally disagree or are blank)."""
    sql = f"""
        WITH ranked AS (
          SELECT Channel AS platform, Master_Title AS product_title,
                 Main_Category AS category, COUNT(*) AS cnt
          FROM {CATEGORY_TABLE}
          WHERE Main_Category IS NOT NULL AND Main_Category != '#N/A'
          GROUP BY 1, 2, 3
        )
        SELECT platform, product_title, category
        FROM ranked
        QUALIFY ROW_NUMBER() OVER (PARTITION BY platform, product_title ORDER BY cnt DESC) = 1
    """
    return client.query(sql, location=CATEGORY_LOCATION).to_dataframe()


SPARK_CHARS = "▁▂▃▄▅▆▇█"


def compute_trend_stats(trend_df: pd.DataFrame) -> pd.DataFrame:
    """Per (platform, product_title): the week-ordered 1-3 star count
    history (for the sparkline), a per-week flag for whether THAT week's
    rise alone crossed the product's size-adjusted severity bar (same
    bucket/threshold as severity_threshold() — not just any uptick), how
    many of the most recent weeks did that BACK TO BACK (the streak this
    needs to actually mean something — a +1 for 3 weeks shouldn't read
    the same as a +50 for 3 weeks), and the TOTAL rise across that
    streak.

    Reindexed onto the FULL set of calendar weeks in the window first —
    a product with a scrape gap (missing week) must never have its two
    neighboring rows read as back-to-back just because they're adjacent
    ROWS; a gap becomes a NaN week here, which breaks the streak, same
    as any other missing value."""
    if trend_df.empty:
        return pd.DataFrame(columns=["platform", "product_title", "low_star_history",
                                      "week_broke_threshold", "threshold_streak", "streak_delta"])

    full_weeks = sorted(trend_df["week_start"].unique())
    pivot = trend_df.pivot_table(index=["platform", "product_title"], columns="week_start",
                                  values="current_low_star_ratings")
    pivot = pivot.reindex(columns=full_weeks)

    rows = []
    for (platform, product_title), row in pivot.iterrows():
        history = row.tolist()

        # week_broke_threshold[i] = did the rise INTO week i cross that
        # week's size-bucket threshold (vs. week i-1)? Index 0 (oldest,
        # no prior week in the window) is always False.
        week_broke_threshold = [False]
        for i in range(1, len(history)):
            prev, curr = history[i - 1], history[i]
            if pd.isna(prev) or pd.isna(curr):
                week_broke_threshold.append(False)
                continue
            thresh = severity_threshold(prev, platform)
            week_broke_threshold.append(thresh is not None and (curr - prev) >= thresh)

        threshold_streak = 0
        for broke in reversed(week_broke_threshold[1:]):
            if broke:
                threshold_streak += 1
            else:
                break

        streak_delta = None
        if threshold_streak > 0:
            start_val = history[len(history) - 1 - threshold_streak]
            end_val = history[-1]
            if pd.notna(start_val) and pd.notna(end_val):
                streak_delta = end_val - start_val

        rows.append({"platform": platform, "product_title": product_title,
                      "low_star_history": history, "week_broke_threshold": week_broke_threshold,
                      "threshold_streak": threshold_streak, "streak_delta": streak_delta})
    return pd.DataFrame(rows)


def line_chart(history, week_broke_threshold=None, width=80, height=26, pad=4):
    """Tiny inline-SVG line graph of the 1-3 star count over the last
    TREND_WEEKS, scaled to THIS product's own min/max (not a shared
    scale — a product with 10 bad reviews and one with 1000 both need
    to show their own shape). Each week is a dot on the line; a dot is
    red if THAT week's rise crossed the severity bar
    (week_broke_threshold), gray otherwise — so the line shows the
    overall trend and the dots show exactly which weeks were the
    problem."""
    vals = [v for v in history if pd.notna(v)]
    if len(vals) < 2:
        return "—"
    lo, hi = min(vals), max(vals)
    span = hi - lo
    flags = week_broke_threshold or [False] * len(history)
    n = len(history)
    step = (width - 2 * pad) / (n - 1) if n > 1 else 0

    points = []
    for i, v in enumerate(history):
        if pd.isna(v):
            points.append(None)
            continue
        x = pad + i * step
        y = pad + (height - 2 * pad) * (1 - ((v - lo) / span if span else 0.5))
        points.append((x, y))

    # One <polyline> per unbroken run of real points, so a missing week
    # (NaN) breaks the line instead of drawing a false connection across it.
    lines = []
    run = []
    for p in points:
        if p is None:
            if len(run) > 1:
                lines.append(run)
            run = []
        else:
            run.append(p)
    if len(run) > 1:
        lines.append(run)

    polylines = "".join(
        f'<polyline points="{" ".join(f"{x:.1f},{y:.1f}" for x, y in run)}" '
        f'fill="none" stroke="#9aa0a8" stroke-width="1.5"/>'
        for run in lines
    )
    dots = "".join(
        f'<circle cx="{x:.1f}" cy="{y:.1f}" r="2.2" fill="{"#c0392b" if broke else "#6b7280"}"/>'
        for (x, y), broke in zip((p for p in points if p is not None),
                                  (f for p, f in zip(points, flags) if p is not None))
    )
    return (f'<svg width="{width}" height="{height}" viewBox="0 0 {width} {height}" '
            f'style="vertical-align:middle;">{polylines}{dots}</svg>')


def find_alerts(df: pd.DataFrame) -> pd.DataFrame:
    """Apply the three alert rules and attach a human-readable reason to
    every row that trips at least one of them."""
    if df.empty:
        return df

    has_history   = df["previous_rating"].notna()
    low_rating    = df["current_rating"] < LOW_RATING_THRESHOLD
    rating_drop   = has_history & (df["rating_diff"] <= -RATING_DROP_THRESHOLD)

    # OPTION 2: the 3rd rule uses the SAME platform+size severity bar that
    # decides HIGH SEVERITY marking, instead of a flat percentage. A
    # percentage makes a tiny product's small absolute move look huge
    # (e.g. 14 -> 24 = +71%) while understating a big product's genuinely
    # large real jump (it's a small % of a big base) — the bar is
    # calibrated per platform+size from real history, so it doesn't have
    # either problem.
    low_star_delta = df["current_low_star_ratings"] - df["previous_low_star_ratings"]
    severity_bar = pd.Series(
        [severity_threshold(prev, plat) for prev, plat in zip(df["previous_low_star_ratings"], df["platform"])],
        index=df.index,
    )
    count_change = df["previous_low_star_ratings"].notna() & severity_bar.notna() & (low_star_delta >= severity_bar)

    flagged = df[low_rating | rating_drop | count_change].copy()
    if flagged.empty:
        return flagged

    flagged["_low_star_delta"] = low_star_delta.loc[flagged.index]
    flagged["_severity_bar"]   = severity_bar.loc[flagged.index]

    def reasons(row):
        """Plain-language reasons for a stakeholder audience — the exact
        figures are already visible in their own columns, so these just
        name which rule(s) tripped rather than repeating raw numbers."""
        r = []
        if row["current_rating"] < LOW_RATING_THRESHOLD:
            r.append(f"Rating below {LOW_RATING_THRESHOLD}")
        if pd.notna(row["previous_rating"]) and row["rating_diff"] <= -RATING_DROP_THRESHOLD:
            r.append("Rating declined vs last week")
        if pd.notna(row["_severity_bar"]) and row["_low_star_delta"] >= row["_severity_bar"]:
            r.append(f"Negative ratings rose +{row['_low_star_delta']:.0f}, above the normal "
                     f"bar (+{row['_severity_bar']:.0f}) for a product this size on this platform")
        return "; ".join(r)

    flagged["alert_reason"] = flagged.apply(reasons, axis=1)

    # Group rows into 3 priority tiers: rating below threshold first, then
    # ANY rating change (increase or decrease, not just a drop past
    # RATING_DROP_THRESHOLD), then rows where only the 1-3 star count
    # moved (rating itself unchanged). A row that qualifies for more than
    # one tier is grouped under the highest-priority one it hit.
    # Worst-first within each group (lowest rating / biggest rating swing
    # / most-over-bar for the count-only group).
    is_low_rating  = low_rating.loc[flagged.index]
    rating_changed = flagged["rating_diff"].notna() & (flagged["rating_diff"] != 0)

    tier = pd.Series(3, index=flagged.index)
    tier[rating_changed] = 2
    tier[is_low_rating]  = 1

    # Tier-3 sort key: how many TIMES over its own bar the rise is
    # (delta ÷ bar) — a ratio, not the raw delta and not a percentage.
    # A ratio puts every product on the same "how unusual is this for
    # something this size" scale regardless of how big that bar itself
    # is: a small product 2x over its tiny bar correctly outranks a huge
    # product only 1.05x over its huge bar, even though the huge
    # product's raw rise number is much bigger.
    ratio_over_bar = flagged["_low_star_delta"] / flagged["_severity_bar"]
    severity = -ratio_over_bar
    severity[rating_changed] = flagged.loc[rating_changed, "rating_diff"]
    severity[is_low_rating]  = flagged.loc[is_low_rating, "current_rating"]

    return (
        flagged.assign(_tier=tier, _severity=severity)
               .sort_values(["_tier", "_severity", "platform", "product_title"])
               .drop(columns=["_tier", "_severity", "_low_star_delta", "_severity_bar"])
    )


def build_key_points(flagged: pd.DataFrame, is_high_severity: pd.Series, threshold_streak: pd.Series,
                      streak_delta: pd.Series, max_points: int = 3) -> str:
    """A one-line gist plus 2-3 named bullets at the very top of the
    email, so the reader gets the point before reading the table at
    all. Only HIGH SEVERITY products (broke the bar HIGH_SEVERITY_STREAK_MIN+
    weeks straight) show up here — that's the one list of "this needs
    attention," ranked by streak length then by how big the jump was."""
    candidates = flagged.loc[is_high_severity].copy()
    if candidates.empty:
        return ""

    candidates["kp_streak"] = threshold_streak.loc[candidates.index]
    candidates["kp_streak_delta"] = streak_delta.loc[candidates.index].fillna(0)
    candidates = candidates.sort_values(["kp_streak", "kp_streak_delta"], ascending=False)
    shown, remainder = candidates.head(max_points), max(0, len(candidates) - max_points)

    bullets = "".join(
        f"<li><b>{html.escape(str(row.product_title))}</b> ({html.escape(str(row.platform))}) — "
        f"bad reviews broke the severity bar {int(row.kp_streak)} weeks straight, up "
        f"{row.kp_streak_delta:+.0f} total over that run.</li>"
        for row in shown.itertuples()
    )
    more = f"<li>...and {remainder} more below.</li>" if remainder else ""
    return f"""
        <p style="font-weight:600;margin:16px 0 4px 0;">Key Points</p>
        <p style="margin:0 0 6px 0;font-size:13px;">{len(candidates)} product(s) have a SUSTAINED problem —
        bad reviews breaking the severity bar for {HIGH_SEVERITY_STREAK_MIN}+ weeks straight (not just one bad
        week). Read these first:</p>
        <ul style="margin:0 0 10px 0;padding-left:20px;font-size:13px;">{bullets}{more}</ul>
    """


def build_category_summary(flagged: pd.DataFrame, is_high_severity: pd.Series) -> str:
    """Rollup of the ALREADY-flagged products by category — lets the team
    spot 'half our serums are flagged this week' instead of only seeing
    one row at a time. Shown once, at the top of the email, before the
    per-product table."""
    cat = pd.DataFrame({
        "category": flagged["category"].fillna("Uncategorized"),
        "is_high_severity": is_high_severity.values,
    })
    grouped = (
        cat.groupby("category")
           .agg(flagged_products=("category", "size"), high_severity=("is_high_severity", "sum"))
           .reset_index()
           .sort_values("flagged_products", ascending=False)
    )
    if grouped.empty:
        return ""

    rows = "".join(
        f"<tr><td>{html.escape(str(r.category))}</td>"
        f"<td style='text-align:right;'>{int(r.flagged_products)}</td>"
        f"<td style='text-align:right;'>{int(r.high_severity)}</td></tr>"
        for r in grouped.itertuples()
    )
    return f"""
        <p style="font-weight:600;margin:18px 0 4px 0;">Flagged by Category</p>
        <table class="category-table">
          <thead><tr><th>Category</th><th style="text-align:right;">Flagged</th><th style="text-align:right;">High Severity</th></tr></thead>
          <tbody>{rows}</tbody>
        </table>
    """


def build_email_body(flagged: pd.DataFrame, category_map: pd.DataFrame = None,
                      trend_df: pd.DataFrame = None) -> str:
    if flagged.empty:
        return """
        <html><body style="font-family: 'Segoe UI', Arial, sans-serif; color:#222;">
          <p>Hi Team,</p>
          <p>No products tripped a rating or rating-count alert in this run.</p>
          <br><p>Regards,<br>BI Team</p>
        </body></html>
        """

    flagged = flagged.copy()

    if category_map is not None and not category_map.empty:
        flagged = flagged.merge(category_map, on=["platform", "product_title"], how="left")
    else:
        flagged["category"] = None

    trend_stats = compute_trend_stats(trend_df) if trend_df is not None else pd.DataFrame(
        columns=["platform", "product_title", "low_star_history", "week_broke_threshold",
                 "threshold_streak", "streak_delta"])
    flagged = flagged.merge(trend_stats, on=["platform", "product_title"], how="left")
    flagged["threshold_streak"] = flagged["threshold_streak"].fillna(0).astype(int)
    flagged["low_star_history"] = flagged["low_star_history"].apply(lambda h: h if isinstance(h, list) else [])
    flagged["week_broke_threshold"] = flagged["week_broke_threshold"].apply(lambda f: f if isinstance(f, list) else [])

    def date_range_label(raw_dates):
        """A single date if every row shares the same week, else a
        'lo to hi' range — shown once in the column header instead of
        repeating the same date on every row."""
        dates = pd.to_datetime(raw_dates).dropna()
        if dates.empty:
            return ""
        lo, hi = dates.min().strftime("%d-%m-%Y"), dates.max().strftime("%d-%m-%Y")
        return lo if lo == hi else f"{lo} to {hi}"

    current_label  = date_range_label(flagged["extraction_date"])
    previous_label = date_range_label(flagged["previous_extraction_date"])

    def header(main, date_label):
        """Same two-line structure (bold label, bold date) for every
        dated column, so all five rating/count/change headers line up
        visually instead of each having its own ad-hoc formatting."""
        if not date_label:
            return main
        return (f'{main}<br>'
                f'<span style="font-size:11px;font-weight:700;">{date_label}</span>')

    # Direction of the 1-3 star count change vs last week: up (more
    # negative reviews) is flagged red, down (fewer) is flagged green,
    # flat/unknown stays plain.
    direction = pd.Series("flat", index=flagged.index)
    direction[flagged["low_star_pct_change"] > 0] = "up"
    direction[flagged["low_star_pct_change"] < 0] = "down"

    # Direction of the overall rating itself vs last week — inverted
    # sense from the star-count coloring above: a higher rating is good
    # (green), a lower rating is bad (red). A rating below the low-rating
    # threshold is always forced red, even if it happens to have ticked
    # up vs last week — being under 4.0 is itself the problem.
    rating_direction = pd.Series("flat", index=flagged.index)
    rating_direction[flagged["rating_diff"] > 0] = "up"
    rating_direction[flagged["rating_diff"] < 0] = "down"
    rating_direction[flagged["current_rating"] < LOW_RATING_THRESHOLD] = "down"

    # Raw count change (current - previous), shown instead of the percent
    # change — a swing like 14 -> 24 reads as a big percentage even though
    # the underlying count is tiny, so the plain number is clearer.
    flagged["low_star_delta"] = flagged["current_low_star_ratings"] - flagged["previous_low_star_ratings"]

    # HIGH SEVERITY = a SUSTAINED problem: the weekly rise broke the
    # size-adjusted severity bar HIGH_SEVERITY_STREAK_MIN+ weeks in a
    # row, back to back (see HIGH_SEVERITY_STREAK_MIN in the config).
    # A single bad week on its own is NOT high severity — that's just a
    # red dot on this week's point in the trend graph below, nothing
    # more; marked, never removed, every flagged row still appears.
    threshold_streak_values = flagged["threshold_streak"].copy()
    streak_delta_values = flagged["streak_delta"].copy()
    is_high_severity = threshold_streak_values >= HIGH_SEVERITY_STREAK_MIN

    key_points_html = build_key_points(flagged, is_high_severity, threshold_streak_values, streak_delta_values)
    category_summary_html = build_category_summary(flagged, is_high_severity)

    # Trend column (line graph, with threshold-breaking weeks marked as
    # a red dot) — computed from the raw history/flag lists before
    # anything below overwrites these into styled strings.
    flagged["trend_spark"] = [
        line_chart(h, f) for h, f in zip(flagged["low_star_history"], flagged["week_broke_threshold"])
    ]

    COLOR_UP, COLOR_DOWN = "#c0392b", "#1e8449"

    def styled(text, dirn, up_color=COLOR_UP, down_color=COLOR_DOWN):
        if dirn == "up":
            return f'<span style="color:{up_color};font-weight:700;">{text}</span>'
        if dirn == "down":
            return f'<span style="color:{down_color};font-weight:700;">{text}</span>'
        return text

    flagged["current_rating"] = [
        styled(f"{v:.2f}", d, up_color=COLOR_DOWN, down_color=COLOR_UP) if pd.notna(v) else "N/A"
        for v, d in zip(flagged["current_rating"], rating_direction)
    ]
    flagged["previous_rating"] = flagged["previous_rating"].map(lambda v: f"{v:.2f}" if pd.notna(v) else "N/A")
    flagged["current_low_star_ratings"] = [
        styled(f"{int(v)}", d) if pd.notna(v) else "N/A"
        for v, d in zip(flagged["current_low_star_ratings"], direction)
    ]
    flagged["low_star_delta"] = [
        styled(f"{v:+.0f} ({p:+.1f}%)" if pd.notna(p) else f"{v:+.0f}", d) if pd.notna(v) else "N/A"
        for v, p, d in zip(flagged["low_star_delta"], flagged["low_star_pct_change"], direction)
    ]

    display_cols = {
        "platform":                  "Platform",
        "product_title":             "Product",
        "current_rating":            header("Current Rating", current_label),
        "previous_rating":           header("Previous Rating", previous_label),
        "current_low_star_ratings":  header("Current 1-3 Star Ratings", current_label),
        "low_star_delta":            header("1-3 Star Ratings Δ", current_label),
        "trend_spark":               f"Trend<br><span style='font-size:11px;font-weight:700;'>last {TREND_WEEKS} wks</span>",
    }
    def product_cell(title, url, severe, threshold_streak, streak_delta):
        """Product name plus a clickable link icon to the live listing —
        link omitted when a product has no URL (shouldn't normally happen,
        but an unmapped/edge-case product could reach here without one).
        A HIGH SEVERITY row (broke the bar HIGH_SEVERITY_STREAK_MIN+
        weeks straight) gets a red badge naming the streak; this is the
        ONLY badge now — a single bad week on its own gets no badge,
        just its red dot on the trend graph. Doesn't remove the row —
        just a marker."""
        escaped_title = html.escape(str(title))
        badge = ""
        if severe:
            delta_text = f", +{streak_delta:.0f}" if pd.notna(streak_delta) else ""
            badge = (f' <span style="background:#c0392b;color:#fff;font-size:10px;'
                     f'font-weight:700;padding:2px 6px;border-radius:3px;'
                     f'white-space:nowrap;">HIGH SEVERITY ({int(threshold_streak)} WKS{delta_text})</span>')
        if pd.isna(url) or not url:
            return escaped_title + badge
        return (f'{escaped_title} '
                f'<a href="{html.escape(str(url))}" target="_blank" '
                f'style="text-decoration:none;" title="View product listing">🔗</a>{badge}')

    # escape=False below is needed so the <br>/<span>/<a> markup above
    # renders as actual HTML rather than literal text — so free-text
    # columns (which to_html would otherwise auto-escape) must be escaped
    # by hand first.
    flagged["platform"]      = flagged["platform"].map(lambda v: html.escape(str(v)))
    flagged["product_title"] = [
        product_cell(t, u, s, w, sd) for t, u, s, w, sd in
        zip(flagged["product_title"], flagged["product_url"], is_high_severity,
            threshold_streak_values, streak_delta_values)
    ]

    # Every rule now only fires in the bad direction (rating below
    # threshold, rating dropped, or bad-review count rose) — there's no
    # "good news" row left to group separately, so one plain table covers
    # all of them, worst-first (find_alerts already sorted it that way).
    table_df = flagged[list(display_cols.keys())].rename(columns=display_cols)
    html_table = table_df.to_html(index=False, border=0, justify="center", classes="table", escape=False)

    # Highlight the ENTIRE row (not just the badge) for HIGH SEVERITY
    # products, so a sustained problem is impossible to miss while
    # scrolling — to_html() always emits body rows as a bare "<tr>", in
    # the same order as `flagged`, so each can be swapped in turn.
    row_parts = html_table.split("<tr>")
    html_table = row_parts[0] + "".join(
        (f'<tr style="background:#fdecea;">{part}' if severe else f'<tr>{part}')
        for part, severe in zip(row_parts[1:], is_high_severity)
    )

    n_amazon   = int((flagged["platform"] == "Amazon").sum())
    n_flipkart = len(flagged) - n_amazon
    n_up       = int((direction == "up").sum())
    n_high_severity = int(is_high_severity.sum())

    return f"""
    <html>
    <head>
        <style>
            body {{
                font-family: 'Segoe UI', Arial, sans-serif;
                color: #222;
            }}
            .summary {{
                width: 100%;
                margin: 16px 0 20px 0;
                border-collapse: collapse;
            }}
            .summary td {{
                padding: 12px 18px;
                background-color: #f7f2f1;
                border-left: 4px solid #c0392b;
                font-size: 13px;
            }}
            .summary b {{
                display: block;
                font-size: 20px;
                color: #c0392b;
            }}
            .table {{
                border-collapse: collapse;
                width: 100%;
                font-size: 12.5px;
            }}
            .table th {{
                background-color: #c0392b;
                color: white;
                padding: 10px 8px;
                text-align: left;
                font-weight: 600;
                font-size: 13px;
                line-height: 1.4;
            }}
            .table td {{
                border-bottom: 1px solid #eee;
                padding: 9px 8px;
                vertical-align: top;
            }}
            .table tr:nth-child(even) {{
                background-color: #faf8f7;
            }}
            .table td:nth-child(n+3):nth-child(-n+7) {{
                text-align: right;
                white-space: nowrap;
            }}
            .category-table {{
                border-collapse: collapse;
                font-size: 12.5px;
                margin-bottom: 10px;
            }}
            .category-table th {{
                background-color: #f0e4e2;
                padding: 6px 14px;
                text-align: left;
                font-size: 12px;
            }}
            .category-table td {{
                padding: 6px 14px;
                border-bottom: 1px solid #eee;
            }}
            .legend {{
                font-size: 11.5px;
                color: #666;
                margin-top: 10px;
            }}
            .legend .swatch-up {{
                color: #c0392b;
                font-weight: 700;
            }}
            .legend .swatch-down {{
                color: #1e8449;
                font-weight: 700;
            }}
        </style>
    </head>
    <body>
        <p>Hi Team,</p>
        <p>The table below summarizes {len(flagged)} product(s) across Amazon and Flipkart that require
        review, based on rating or negative-rating-volume changes between
        {previous_label or "last week"} and {current_label or "this week"}.</p>

        <table class="summary"><tr>
            <td>Total Flagged<b>{len(flagged)}</b></td>
            <td>Amazon<b>{n_amazon}</b></td>
            <td>Flipkart<b>{n_flipkart}</b></td>
            <td>Rising Negative Ratings<b>{n_up}</b></td>
            <td>High Severity<b>{n_high_severity}</b></td>
        </tr></table>

        {key_points_html}

        {category_summary_html}

        {html_table}

        <p class="legend">
            <span class="swatch-up">Red</span> = worse than last week (rating dropped, or 1-3 star count rose),
            or rating is below {LOW_RATING_THRESHOLD} &nbsp;|&nbsp;
            <span class="swatch-down">Green</span> = better than last week (rating rose, or 1-3 star count dropped).<br>
            <b style="background:#c0392b;color:#fff;font-size:10px;padding:2px 6px;border-radius:3px;">HIGH SEVERITY (N WKS, +X)</b>
            = a SUSTAINED problem: the weekly rise crossed this product's size-adjusted bar for N weeks in a
            row, back to back — e.g. "HIGH SEVERITY (3 WKS, +150)" means the last 3 weeks each individually
            broke the bar, up 150 total over that run. Bar is set separately per platform, since Flipkart's
            bad-review counts run far higher than Amazon's — Amazon: +6 (small products), +9 (medium), +30
            (large); Flipkart: +12 (small), +20 (medium), +290 (large). The row is also shaded red so it's
            impossible to miss while scrolling. A product that breaks the bar for just ONE week (not
            {HIGH_SEVERITY_STREAK_MIN} straight) is NOT high severity — it only shows up as a single red dot
            on its Trend graph below, nothing more.<br>
            <b>Trend</b> = a line graph of the 1-3 star count over the last {TREND_WEEKS} weeks (left = oldest,
            right = this week), scaled to that product's own range. Each week is a dot; a dot is
            <span style="color:#c0392b;font-weight:700;">red</span> if THAT week's jump broke the severity bar,
            gray otherwise. "—" means not enough history yet.<br>
            <b>Key Points</b> (above) names the HIGH SEVERITY products up front, with the gist in one line, so
            you know what matters before reading the table at all.<br>
            <b>Flagged by Category</b> (above) rolls up this week's flagged products by category, so a whole
            category trending bad (not just one product) stands out.
        </p>

        <br>
        <p>Regards,<br>BI Team</p>
    </body>
    </html>
    """


def send_email(sender_email, sender_password, recipient_email, cc_email, subject, body):
    msg = MIMEMultipart()
    msg["From"] = sender_email
    msg["To"] = recipient_email
    if cc_email:
        msg["Cc"] = cc_email
    msg["Subject"] = subject
    msg.attach(MIMEText(body, "html"))

    # recipient_email / cc_email are comma-separated strings (for the
    # human-readable To/Cc headers above); smtplib's envelope needs each
    # address as its own list entry, so split them out here.
    to_list = [addr.strip() for addr in recipient_email.split(",") if addr.strip()]
    cc_list = [addr.strip() for addr in cc_email.split(",") if addr.strip()] if cc_email else []
    all_recipients = to_list + cc_list

    server = smtplib.SMTP("smtp.gmail.com", 587)
    server.starttls()
    server.login(sender_email, sender_password)
    server.sendmail(sender_email, all_recipients, msg.as_string())
    server.quit()


def main():
    email_password = Variable.get("EMAIL_PASSWORD")

    client = get_bq_client()
    latest = load_latest_staging_rows(client)
    flagged = find_alerts(latest)

    category_map = load_category_map(client) if not flagged.empty else None
    trend_df = load_trend_history(client) if not flagged.empty else None

    subject = (
        f"Rating Monitoring Alert — {len(flagged)} product(s) flagged"
        if not flagged.empty else
        "Rating Monitoring Alert — No issues found"
    )
    body = build_email_body(flagged, category_map, trend_df)

    send_email(SENDER_EMAIL, email_password, RECIPIENT_EMAIL, CC_EMAIL, subject, body)
    print(f"Rating alert email sent: {len(flagged)} product(s) flagged.")


if __name__ == "__main__":
    main()
