import duckdb
import logging
import os

import hydra
from omegaconf import DictConfig

LOGGER = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)

def get_county_counts_yearly(denom_prefix, admissions_prefix, unique_county_prefix, year):
    return f"""
        WITH annual_bene_counts AS (
            SELECT
                county,
                state,
                year,
                COUNT(*) AS n_bene__total,
                SUM(age_65plus_ind) AS n_bene__65plus,
                SUM(ffs_ind) AS n_bene__ffs,
                SUM(ffs65plus_ind) AS n_bene__ffs65plus,
                SUM(disabled_ind) AS n_bene__disabled,
                SUM(sample_20pct_ind) AS n_bene__sample20pct
            FROM read_parquet('{denom_prefix}_{year}.parquet')
            GROUP BY county, state, year
        ),
        admission_counts AS (
            SELECT
                d.county,
                d.state,
                d.year,
                COUNT(*) AS n_adm__total,
                SUM(d.age_65plus_ind) AS n_adm__65plus,
                SUM(d.ffs_ind) AS n_adm__ffs,
                SUM(d.ffs65plus_ind) AS n_adm__ffs65plus,
                SUM(d.disabled_ind) AS n_adm__disabled,
                SUM(d.sample_20pct_ind) AS n_adm__sample20pct
            FROM read_parquet('{admissions_prefix}_{year}.parquet') AS i
            INNER JOIN read_parquet('{denom_prefix}_{year}.parquet') AS d 
                ON i.bene_id = d.bene_id
            GROUP BY d.county, d.state, d.year
        ),
        unique_county AS (
            SELECT county,state,year
            FROM read_parquet('{unique_county_prefix}_{year}.parquet')
            UNION
            SELECT county,state,year
            FROM annual_bene_counts
        )
        SELECT
            uc.county,
            uc.state,
            uc.year,
            -- denom counts
            COALESCE(b.n_bene__total, 0) AS n_bene__total,
            COALESCE(b.n_bene__65plus, 0) AS n_bene__65plus,
            COALESCE(b.n_bene__ffs, 0) AS n_bene__ffs,
            COALESCE(b.n_bene__ffs65plus, 0) AS n_bene__ffs65plus,
            COALESCE(b.n_bene__disabled, 0) AS n_bene__disabled,
            COALESCE(b.n_bene__sample20pct, 0) AS n_bene__sample20pct,
            -- admission counts
            COALESCE(a.n_adm__total, 0) AS n_adm__total,
            COALESCE(a.n_adm__65plus, 0) AS n_adm__65plus,
            COALESCE(a.n_adm__ffs, 0) AS n_adm__ffs,
            COALESCE(a.n_adm__ffs65plus, 0) AS n_adm__ffs65plus,
            COALESCE(a.n_adm__disabled, 0) AS n_adm__disabled,
            COALESCE(a.n_adm__sample20pct, 0) AS n_adm__sample20pct
        FROM unique_county AS uc
        LEFT JOIN annual_bene_counts AS b
            ON uc.county = b.county
            AND uc.state = b.state
            AND uc.year = b.year
        LEFT JOIN admission_counts AS a
            ON uc.county = a.county
            AND uc.state = a.state
            AND uc.year = a.year
    """


def get_county_counts_daily(denom_prefix, admissions_prefix, unique_county_prefix, year):
    return f"""
        WITH annual_bene_counts AS (
            SELECT
                county,
                state,
                COUNT(*) AS n_bene__total,
                SUM(age_65plus_ind) AS n_bene__65plus,
                SUM(ffs_ind) AS n_bene__ffs,
                SUM(ffs65plus_ind) AS n_bene__ffs65plus,
                SUM(disabled_ind) AS n_bene__disabled,
                SUM(sample_20pct_ind) AS n_bene__sample20pct
            FROM read_parquet('{denom_prefix}_{year}.parquet')
            GROUP BY county, state
        ),
        admission_counts AS (
            SELECT
                d.county,
                d.state,
                i.admission_date AS date,
                COUNT(*) AS n_adm__total,
                SUM(d.age_65plus_ind) AS n_adm__65plus,
                SUM(d.ffs_ind) AS n_adm__ffs,
                SUM(d.ffs65plus_ind) AS n_adm__ffs65plus,
                SUM(d.disabled_ind) AS n_adm__disabled,
                SUM(d.sample_20pct_ind) AS n_adm__sample20pct
            FROM read_parquet('{admissions_prefix}_{year}.parquet') AS i
            INNER JOIN read_parquet('{denom_prefix}_{year}.parquet') d
                ON i.bene_id = d.bene_id
            GROUP BY d.county, d.state, i.admission_date
        ),
        unique_county AS (
            SELECT county,state
            FROM read_parquet('{unique_county_prefix}_{year}.parquet')
            UNION
            SELECT county,state
            FROM annual_bene_counts
        ),
        all_dates AS (
            SELECT UNNEST(GENERATE_SERIES(
                DATE '{year}-01-01', DATE '{year}-12-31', INTERVAL '1 day'
            ))::DATE AS date
        ),
        all_county_dates AS (
            SELECT uc.county, uc.state, d.date
            FROM unique_county uc
            CROSS JOIN all_dates d
        )
        SELECT
            cd.county,
            cd.state,
            cd.date,
            -- denom counts
            COALESCE(c.n_bene__total, 0) AS n_bene__total,
            COALESCE(c.n_bene__65plus, 0) AS n_bene__65plus,
            COALESCE(c.n_bene__ffs, 0) AS n_bene__ffs,
            COALESCE(c.n_bene__ffs65plus, 0) AS n_bene__ffs65plus,
            COALESCE(c.n_bene__disabled, 0) AS n_bene__disabled,
            COALESCE(c.n_bene__sample20pct, 0) AS n_bene__sample20pct,
            -- admission counts
            COALESCE(adm.n_adm__total, 0) AS n_adm__total,
            COALESCE(adm.n_adm__65plus, 0) AS n_adm__65plus,
            COALESCE(adm.n_adm__ffs, 0) AS n_adm__ffs,
            COALESCE(adm.n_adm__ffs65plus, 0) AS n_adm__ffs65plus,
            COALESCE(adm.n_adm__disabled, 0) AS n_adm__disabled,
            COALESCE(adm.n_adm__sample20pct, 0) AS n_adm__sample20pct
        FROM all_county_dates cd
        LEFT JOIN annual_bene_counts c
            ON cd.county = c.county
            AND cd.state = c.state
        LEFT JOIN admission_counts adm
            ON cd.county = adm.county
            AND cd.state = adm.state
            AND cd.date = adm.date
    """

@hydra.main(config_path="../conf", config_name="config", version_base=None)
def main(cfg: DictConfig):
    year = int(cfg.run.year)
    freq = cfg.run.temporal_frequency

    geo_dir = cfg.datapaths.dirs.input.us_geoboundaries__census
    denom_prefix = f"{cfg.datapaths.dirs.input.denom}/denom"
    admissions_prefix = (f"{cfg.datapaths.dirs.output.admissions}/admissions")
    output_dir = cfg.datapaths.dirs.output.county[freq]
    output_file = cfg.run.get("output_file") or f"{output_dir}/counts_{year}.parquet"

    params = dict(
        denom_prefix=denom_prefix,
        admissions_prefix=admissions_prefix,
        unique_county_prefix=f"{geo_dir}/us_uniqueid__census/county_yearly/us_uniqueid__census__county_yearly_",
        year=year,
    )

    if freq == "yearly":
        query = get_county_counts_yearly(**params)
    elif freq == "daily":
        query = get_county_counts_daily(**params)
    else:
        raise ValueError(f"Unsupported temporal_frequency: {freq}")

    os.makedirs(os.path.dirname(output_file), exist_ok=True)

    LOGGER.info("Preparing %s county beneficiary and admission counts", freq)
    with duckdb.connect(":memory:") as conn:
        result = conn.sql(query)
        LOGGER.info("rows: %s", result.count("*").fetchone())
        LOGGER.info("head:\n%s", result.limit(5).fetchdf())
        LOGGER.info("Writing output to %s", output_file)
        result.write_parquet(output_file)


if __name__ == "__main__":
    main()