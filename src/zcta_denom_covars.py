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


DENOM_FILTERS = {
    "total": "TRUE",
    "ffs": "ffs_ind = 1",
    "65plus": "age_65plus_ind = 1",
    "ffs65plus": "ffs65plus_ind = 1",
    "disabled": "disabled_ind = 1",
    "sample_20pct": "sample_20pct_ind = 1"
}


def get_denom_covars():
    return """
        COUNT(*) AS n_bene,

        100.0 * AVG(CASE WHEN sex = 1 THEN 1.0 ELSE 0.0 END) AS male_pct,
        100.0 * AVG(CASE WHEN sex = 2 THEN 1.0 ELSE 0.0 END) AS female_pct,

        AVG(age_dob) AS mean_age,

        100.0 * AVG(CASE WHEN age_dob < 65 THEN 1.0 ELSE 0.0 END) AS age_under_65_pct,
        100.0 * AVG(CASE WHEN age_dob BETWEEN 65 AND 74 THEN 1.0 ELSE 0.0 END) AS age_65_74_pct,
        100.0 * AVG(CASE WHEN age_dob BETWEEN 75 AND 84 THEN 1.0 ELSE 0.0 END) AS age_75_84_pct,
        100.0 * AVG(CASE WHEN age_dob BETWEEN 85 AND 94 THEN 1.0 ELSE 0.0 END) AS age_85_94_pct,
        100.0 * AVG(CASE WHEN age_dob BETWEEN 95 AND 104 THEN 1.0 ELSE 0.0 END) AS age_95_104_pct,
        100.0 * AVG(CASE WHEN age_dob BETWEEN 105 AND 115 THEN 1.0 ELSE 0.0 END) AS age_105_115_pct,

        100.0 * AVG(CASE WHEN race = 0 THEN 1.0 ELSE 0.0 END) AS race_unknown_pct,
        100.0 * AVG(CASE WHEN race = 1 THEN 1.0 ELSE 0.0 END) AS race_white_pct,
        100.0 * AVG(CASE WHEN race = 2 THEN 1.0 ELSE 0.0 END) AS race_black_pct,
        100.0 * AVG(CASE WHEN race = 3 THEN 1.0 ELSE 0.0 END) AS race_other_pct,
        100.0 * AVG(CASE WHEN race = 4 THEN 1.0 ELSE 0.0 END) AS race_asian_pct,
        100.0 * AVG(CASE WHEN race = 5 THEN 1.0 ELSE 0.0 END) AS race_hispanic_pct,
        100.0 * AVG(CASE WHEN race = 6 THEN 1.0 ELSE 0.0 END) AS race_ai_an_pct,

        100.0 * AVG(CASE WHEN race_rti = 0 THEN 1.0 ELSE 0.0 END) AS race_rti_unknown_pct,
        100.0 * AVG(CASE WHEN race_rti = 1 THEN 1.0 ELSE 0.0 END) AS race_rti_white_pct,
        100.0 * AVG(CASE WHEN race_rti = 2 THEN 1.0 ELSE 0.0 END) AS race_rti_black_pct,
        100.0 * AVG(CASE WHEN race_rti = 3 THEN 1.0 ELSE 0.0 END) AS race_rti_other_pct,
        100.0 * AVG(CASE WHEN race_rti = 4 THEN 1.0 ELSE 0.0 END) AS race_rti_asian_pct,
        100.0 * AVG(CASE WHEN race_rti = 5 THEN 1.0 ELSE 0.0 END) AS race_rti_hispanic_pct,
        100.0 * AVG(CASE WHEN race_rti = 6 THEN 1.0 ELSE 0.0 END) AS race_rti_ai_an_pct,

        100.0 * AVG(CASE WHEN dual = 1 THEN 1.0 ELSE 0.0 END) AS dual_pct,
        100.0 * AVG(CASE WHEN buyin = 1 THEN 1.0 ELSE 0.0 END) AS buyin_pct,
        100.0 * AVG(CASE WHEN partd = 1 THEN 1.0 ELSE 0.0 END) AS partd_pct
    """

def get_zcta_covars_yearly(denom_prefix, admissions_prefix, unique_zcta_prefix, year, denom,denom_filter,):
    covars = get_denom_covars()
    return f"""
        WITH denom AS (
            SELECT
                bene_id,
                zcta,
                year,
                sex,
                race,
                race_rti,
                age_dob,
                dual,
                buyin,
                partd,
            FROM read_parquet('{denom_prefix}_{year}.parquet')
            WHERE {denom_filter}
        ),
        covars AS (
            SELECT
                zcta,
                year,
                {covars}
            FROM denom
            GROUP BY zcta, year
        ),
        admissions AS (
            SELECT
                d.zcta,
                COUNT(*) AS n_adm
            FROM read_parquet('{admissions_prefix}_{year}.parquet') AS i
            INNER JOIN denom AS d
                ON i.bene_id = d.bene_id
            GROUP BY d.zcta
        ),
        unique_zcta AS (
            SELECT zcta, year
            FROM read_parquet('{unique_zcta_prefix}_{year}.parquet')
        )
        SELECT
            z.zcta,
            z.year,
            '{denom}' AS population,
            c.* EXCLUDE (zcta, year, n_bene),
            COALESCE(a.n_adm, 0)::FLOAT/ NULLIF(c.n_bene, 0) AS adm_rate
        FROM unique_zcta AS z
        LEFT JOIN covars AS c
            ON z.zcta = c.zcta
            AND z.year = c.year
        LEFT JOIN admissions AS a
            ON z.zcta = a.zcta
    """

def get_zcta_covars_daily(denom_prefix, admissions_prefix, unique_zcta_prefix, year, denom, denom_filter,):
    covars = get_denom_covars()
    return f"""
        WITH denom AS (
            SELECT
                bene_id,
                zcta,
                sex,
                race,
                race_rti,
                age_dob,
                dual,
                buyin,
                partd,
            FROM read_parquet('{denom_prefix}_{year}.parquet')
            WHERE {denom_filter}
        ),
        covars AS (
            SELECT
                zcta,
                {covars}
            FROM denom
            GROUP BY zcta
        ),
        admissions AS (
            SELECT
                d.zcta,
                i.admission_date  AS date,
                COUNT(*) AS n_adm
            FROM read_parquet('{admissions_prefix}_{year}.parquet') AS i
            INNER JOIN denom AS d
                ON i.bene_id = d.bene_id
            GROUP BY
                d.zcta, i.admission_date
        ),
        unique_zcta AS (
            SELECT zcta
            FROM read_parquet('{unique_zcta_prefix}_{year}.parquet')
        ),
        zcta_dates AS (
            SELECT
                z.zcta,
                CAST(d.date AS DATE) AS date
            FROM unique_zcta AS z
            CROSS JOIN generate_series(
                DATE '{year}-01-01',
                DATE '{year}-12-31',
                INTERVAL 1 DAY
            ) AS d(date)
        )
        SELECT
            z.zcta,
            z.date,
            '{denom}' AS population,
            c.* EXCLUDE (zcta, n_bene),
            COALESCE(a.n_adm, 0)::FLOAT / NULLIF(c.n_bene, 0) AS adm_rate
        FROM zcta_dates AS z
        LEFT JOIN covars AS c
            ON z.zcta = c.zcta
        LEFT JOIN admissions AS a
            ON z.zcta = a.zcta
            AND z.date = a.date
    """

@hydra.main(config_path="../conf", config_name="config", version_base=None)
def main(cfg: DictConfig):

    year = int(cfg.run.year)
    frequency = cfg.run.temporal_frequency

    denom_prefix = f"{cfg.datapaths.dirs.input.denom}/denom"
    admissions_prefix = f"{cfg.datapaths.dirs.output.admissions}/admissions"

    geo_dir = cfg.datapaths.dirs.input.us_geoboundaries__census
    unique_zcta_prefix = (
        f"{geo_dir}/us_uniqueid__census/"
        f"zcta_yearly/"
        f"us_uniqueid__census__zcta_yearly_"
    )

    output_dir = cfg.datapaths.dirs.output.zcta[frequency]
    os.makedirs(output_dir, exist_ok=True)

    with duckdb.connect() as conn:
        queries = []

        for denom, denom_filter in DENOM_FILTERS.items():
            LOGGER.info(
                "Preparing %s ZCTA admissions covariates for %s, year %s",
                frequency, denom, year,
            )

            if frequency == "yearly":
                query = get_zcta_covars_yearly(
                    denom_prefix,
                    admissions_prefix,
                    unique_zcta_prefix,
                    year,
                    denom,
                    denom_filter,
                )
            else:
                query = get_zcta_covars_daily(
                    denom_prefix,
                    admissions_prefix,
                    unique_zcta_prefix,
                    year,
                    denom,
                    denom_filter,
                )

            queries.append(query)

        combined_query = "\nUNION ALL\n".join(
            f"({query})" for query in queries
        )

        output_file = f"{output_dir}/denom_covars_{year}.parquet"

        LOGGER.info("Writing %s", output_file)
        conn.sql(combined_query).write_parquet(output_file)
        LOGGER.info("Finished writing %s", output_file)


if __name__ == "__main__":
    main()
