from datetime import datetime, timezone

import numpy as np
import pandas as pd
from google.cloud import bigquery

# ── Config ────────────────────────────────────────────────────────────────
PROJECT_ID = "shopify-pubsub-project"

AMZ_RATINGS_TBL = f"`{PROJECT_ID}.Amazon_Market_Sizing.AMZ_Ratings_Top_products`"
SKU_MAP_TBL     = f"`{PROJECT_ID}.Product_SKU_Mapping.Master_SKU_mapping`"
FK_RATINGS_TBL  = f"`{PROJECT_ID}.Project_Goonj_asia.Flipkart_Ratings_Top_Products`"

# Destination staging table the (separate) alert DAG will read from.
# load_table_from_dataframe creates it on first run (autodetect schema).
STAGING_TABLE = f"{PROJECT_ID}.Amazon_Market_Sizing.Rating_Monitoring_Staging"

AMZ_LOCATION = "US"
FK_LOCATION  = "asia-south1"


def get_bq_client(project_id: str = PROJECT_ID) -> bigquery.Client:
    """BigQuery client via Application Default Credentials (the Composer
    environment's service account)."""
    return bigquery.Client(project=project_id)


def _week_start_monday(scraped_date: pd.Series) -> pd.Series:
    """Monday 00:00 of the ISO week containing each timestamp — the pandas
    side of the SQL's DATE_TRUNC(DATE(Scraped_date), WEEK(MONDAY)), so a
    scrape landing anywhere Mon-Sun rolls up to that same week's Monday."""
    ts = pd.to_datetime(scraped_date)
    if ts.dt.tz is not None:
        ts = ts.dt.tz_convert(None)
    return (ts - pd.to_timedelta(ts.dt.weekday, unit="D")).dt.normalize()


# ── Amazon ───────────────────────────────────────────────────────────────

def _load_amazon_title_map(client: bigquery.Client) -> pd.DataFrame:
    """ASIN -> Master_Title, queried in its real region (asia-south1) and
    merged in pandas — it can't be JOINed to the US-region Amazon ratings
    table in a single BigQuery query."""
    sql = f"""
        SELECT Variant_ID AS asin, ANY_VALUE(Master_Title) AS product_title
        FROM {SKU_MAP_TBL}
        WHERE Channel = 'Amazon' AND Variant_ID IS NOT NULL
        GROUP BY Variant_ID
    """
    return client.query(sql, location=FK_LOCATION).to_dataframe()


def build_amazon_weekly(client: bigquery.Client) -> pd.DataFrame:
    """One row per (ASIN, ISO week Mon-Sun) using that week's LATEST scrape
    only — a week with two scrape days would otherwise double-count via
    SUM. Avg_Rating BETWEEN 1 AND 5 works around the scraper's known
    Avg_Rating=0.0 bug. ASIN != 'nan' works around scrape rows where the
    scraper failed to capture an ASIN and wrote the literal string "nan"
    instead of leaving it NULL — left as-is it would otherwise surface as
    a bogus product_title of "nan" downstream.

    AMZ_Ratings_Top_products has one row per (ASIN, Scraped_date, Rating)
    — Rating is the individual star level (1-5), No_of_ratings is the
    count of ratings at that star level, and Avg_Rating is just the
    overall average repeated on every one of those rows. Summing
    No_of_ratings where Rating IN (1,2,3) therefore gives the count of
    1/2/3-star ("low star") ratings for that ASIN/scrape.

    A handful of (ASIN, Scraped_date, Rating) combos have 2 rows instead
    of 1 — a one-off duplicate insert (10 ASINs on 2026-07-07 with
    identical values, plus one ASIN with genuinely different values on
    2025-08-04). per_star collapses those with MAX(No_of_ratings) before
    summing, so a duplicate insert can't double-count the total; MAX also
    picks the higher (i.e. more complete, since counts only grow) of the
    two differing reads for the one non-exact-duplicate case."""
    sql = f"""
        WITH per_star AS (
          SELECT ASIN, Scraped_date, Rating,
                 ANY_VALUE(Avg_Rating)  AS avg_rating,
                 MAX(No_of_ratings)     AS no_of_ratings
          FROM {AMZ_RATINGS_TBL}
          WHERE Avg_Rating BETWEEN 1 AND 5
            AND LOWER(ASIN) != 'nan'
          GROUP BY ASIN, Scraped_date, Rating
        ),
        per_scrape AS (
          SELECT ASIN, Scraped_date,
                 ANY_VALUE(avg_rating) AS avg_rating,
                 SUM(no_of_ratings)    AS total_ratings,
                 SUM(CASE WHEN Rating IN (1, 2, 3) THEN no_of_ratings ELSE 0 END) AS low_star_ratings
          FROM per_star
          GROUP BY ASIN, Scraped_date
        )
        SELECT ASIN, Scraped_date, avg_rating, total_ratings, low_star_ratings
        FROM per_scrape
        QUALIFY ROW_NUMBER() OVER (
          PARTITION BY ASIN, DATE_TRUNC(DATE(Scraped_date), WEEK(MONDAY))
          ORDER BY Scraped_date DESC
        ) = 1
    """
    df = client.query(sql, location=AMZ_LOCATION).to_dataframe()
    if df.empty:
        return df

    df["extraction_week"] = _week_start_monday(df["Scraped_date"])

    title_map = _load_amazon_title_map(client)
    df = df.merge(title_map, left_on="ASIN", right_on="asin", how="left")
    # Unmapped ASIN: keep it visible under its own ASIN rather than
    # silently dropping the row (handles "products with no previous data"
    # gracefully further downstream — LAG just won't find history for it).
    df["product_title"] = df["product_title"].fillna(df["ASIN"])

    # AMZ_Ratings_Top_products has no URL column, but Amazon product pages
    # resolve from the ASIN alone via this fixed pattern.
    df["product_url"] = "https://www.amazon.in/dp/" + df["ASIN"]

    # Roll ASIN variants (pack sizes etc.) up to one row per product title
    # per week: average the rating across variants, sum the counts — the
    # same rule the dashboard's listing-rating/-totals helpers use. The
    # link shown for the rolled-up product is the highest-volume variant's
    # (most representative listing), picked via the total_ratings sort
    # before grouping.
    url_by_product = (
        df.sort_values("total_ratings", ascending=False)
          .groupby(["product_title", "extraction_week"], as_index=False)
          .first()[["product_title", "extraction_week", "product_url"]]
    )
    weekly = (
        df.groupby(["product_title", "extraction_week"], as_index=False)
          .agg(current_rating=("avg_rating", "mean"),
               current_total_ratings=("total_ratings", "sum"),
               current_low_star_ratings=("low_star_ratings", "sum"))
    )
    weekly["current_rating"] = weekly["current_rating"].round(2)
    weekly = weekly.merge(url_by_product, on=["product_title", "extraction_week"], how="left")
    weekly["platform"] = "Amazon"
    return weekly


# ── Flipkart ─────────────────────────────────────────────────────────────

def _load_flipkart_title_map(client: bigquery.Client) -> pd.DataFrame:
    """SKU_ID -> Master_Title, same pattern as _load_amazon_title_map."""
    sql = f"""
        SELECT Parent_SKU AS sku_id, ANY_VALUE(Master_Title) AS product_title
        FROM {SKU_MAP_TBL}
        WHERE Channel = 'Flipkart' AND Parent_SKU IS NOT NULL
        GROUP BY Parent_SKU
    """
    return client.query(sql, location=FK_LOCATION).to_dataframe()


def build_flipkart_weekly(client: bigquery.Client) -> pd.DataFrame:
    """Mirrors build_amazon_weekly exactly. Flipkart_Ratings_Top_Products
    has one row per (SKU_ID, Scraped_date) with a column per star level
    (One_star_ratings .. Five_star_ratings) rather than Amazon's one-row-
    per-star-level layout, so no per-scrape GROUP BY is needed to collapse
    star levels — it's already collapsed. Avg_rating BETWEEN 1 AND 5 drops
    ~46 rows with a NULL Avg_rating (same kind of scraper gap as Amazon's
    Avg_Rating=0.0 bug)."""
    sql = f"""
        WITH per_scrape AS (
          SELECT SKU_ID, Scraped_date,
                 ANY_VALUE(Avg_rating)   AS avg_rating,
                 ANY_VALUE(Product_url)  AS product_url,
                 SUM(No_of_ratings)      AS total_ratings,
                 SUM(One_star_ratings + Two_star_ratings + Three_star_ratings) AS low_star_ratings
          FROM {FK_RATINGS_TBL}
          WHERE Avg_rating BETWEEN 1 AND 5
          GROUP BY SKU_ID, Scraped_date
        )
        SELECT SKU_ID, Scraped_date, avg_rating, product_url, total_ratings, low_star_ratings
        FROM per_scrape
        QUALIFY ROW_NUMBER() OVER (
          PARTITION BY SKU_ID, DATE_TRUNC(DATE(Scraped_date), WEEK(MONDAY))
          ORDER BY Scraped_date DESC
        ) = 1
    """
    df = client.query(sql, location=FK_LOCATION).to_dataframe()
    if df.empty:
        return df

    df["extraction_week"] = _week_start_monday(df["Scraped_date"])

    title_map = _load_flipkart_title_map(client)
    df = df.merge(title_map, left_on="SKU_ID", right_on="sku_id", how="left")
    df["product_title"] = df["product_title"].fillna(df["SKU_ID"])

    # Roll SKU_ID variants up to one row per product title per week, same
    # rule as the Amazon builder — link shown is the highest-volume
    # variant's real Product_url from the source table.
    url_by_product = (
        df.sort_values("total_ratings", ascending=False)
          .groupby(["product_title", "extraction_week"], as_index=False)
          .first()[["product_title", "extraction_week", "product_url"]]
    )
    weekly = (
        df.groupby(["product_title", "extraction_week"], as_index=False)
          .agg(current_rating=("avg_rating", "mean"),
               current_total_ratings=("total_ratings", "sum"),
               current_low_star_ratings=("low_star_ratings", "sum"))
    )
    weekly["current_rating"] = weekly["current_rating"].round(2)
    weekly = weekly.merge(url_by_product, on=["product_title", "extraction_week"], how="left")
    weekly["platform"] = "Flipkart"
    return weekly


# ── Comparison columns (current vs previous week, per platform+product) ──

def add_comparison_columns(df: pd.DataFrame) -> pd.DataFrame:
    df = df.sort_values(["platform", "product_title", "extraction_week"]).copy()
    grp = df.groupby(["platform", "product_title"])

    # New products / products with no earlier week naturally get NaN here
    # via shift() — no special-casing needed.
    df["previous_rating"]           = grp["current_rating"].shift(1)
    df["previous_total_ratings"]    = grp["current_total_ratings"].shift(1)
    df["previous_low_star_ratings"] = grp["current_low_star_ratings"].shift(1)
    df["previous_extraction_date"]  = grp["extraction_week"].shift(1)

    df["rating_diff"] = df["current_rating"] - df["previous_rating"]

    df["total_ratings_pct_change"] = np.where(
        df["previous_total_ratings"].notna() & (df["previous_total_ratings"] != 0),
        (df["current_total_ratings"] - df["previous_total_ratings"]) / df["previous_total_ratings"] * 100,
        np.nan,
    )

    df["low_star_pct_change"] = np.where(
        df["previous_low_star_ratings"].notna() & (df["previous_low_star_ratings"] != 0),
        (df["current_low_star_ratings"] - df["previous_low_star_ratings"]) / df["previous_low_star_ratings"] * 100,
        np.nan,
    )
    return df


def main():
    client = get_bq_client()

    amazon_weekly   = build_amazon_weekly(client)
    flipkart_weekly = build_flipkart_weekly(client)

    combined = pd.concat([amazon_weekly, flipkart_weekly], ignore_index=True, sort=False)
    combined = combined.dropna(subset=["product_title", "extraction_week", "current_rating", "current_total_ratings"])
    combined = combined.drop_duplicates(subset=["platform", "product_title", "extraction_week"])

    staged = add_comparison_columns(combined)
    staged = staged.rename(columns={"extraction_week": "extraction_date"})
    staged = staged[[
        "platform", "product_title", "product_url", "extraction_date",
        "current_rating", "current_total_ratings", "current_low_star_ratings",
        "previous_extraction_date",
        "previous_rating", "previous_total_ratings", "previous_low_star_ratings",
        "rating_diff", "total_ratings_pct_change", "low_star_pct_change",
    ]]
    staged["ingestion_datetime"] = pd.to_datetime(datetime.now(timezone.utc))

    job_config = bigquery.LoadJobConfig(
        write_disposition=bigquery.WriteDisposition.WRITE_TRUNCATE,
        autodetect=True,
    )
    job = client.load_table_from_dataframe(staged, STAGING_TABLE, job_config=job_config)
    job.result()

    print(
        f"Rating_Monitoring_Staging rewritten: {len(staged)} rows "
        f"({staged['platform'].value_counts().to_dict()})"
    )


if __name__ == "__main__":
    main()
