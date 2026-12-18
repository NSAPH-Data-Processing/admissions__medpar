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


def get_county_strat_counts_yearly(denom_prefix, admissions_prefix, unique_county_prefix,year):
    return f"""
        WITH denom AS (
            SELECT
                bene_id,
                year,
                county,
                state,
                CASE
                    WHEN age_dob < 65 THEN '<65'
                    WHEN age_dob BETWEEN 65 AND 74 THEN '[65,74]'
                    WHEN age_dob BETWEEN 75 AND 84 THEN '[75,84]'
                    WHEN age_dob BETWEEN 85 AND 94 THEN '[85,94]'
                    WHEN age_dob BETWEEN 95 AND 104 THEN '[95,104]'
                    WHEN age_dob BETWEEN 105 AND 115 THEN '[105,115]'
                    ELSE NULL
                END AS age_grp,
                sex,
                race,
                race_rti,
                dual,
                hmo,
                buyin,
                partd,
                ffs_ind,
                age_65plus_ind,
                ffs65plus_ind,
                disabled_ind,
                sample_20pct_ind
            FROM read_parquet('{denom_prefix}_{year}.parquet')
        ),
        bene_counts AS (
            SELECT
                county,
                state,
                year,
                age_grp,
                sex,
                race,
                race_rti,
                dual,
                hmo,
                buyin,
                partd,
                COUNT(bene_id) AS n_bene__total,
                SUM(ffs_ind) AS n_bene__ffs,
                SUM(age_65plus_ind) AS n_bene__65plus,
                SUM(ffs65plus_ind) AS n_bene__ffs65plus,
                SUM(disabled_ind) AS n_bene__disabled,
                SUM(sample_20pct_ind) AS n_bene__sample20pct
            FROM denom
            GROUP BY county, state, year, age_grp, sex, race, race_rti, dual, hmo, buyin, partd
        ),
        adm_counts AS (
            SELECT
                d.county,
                d.state,
                d.year,
                d.age_grp,
                d.sex,
                d.race,
                d.race_rti,
                d.dual,
                d.hmo,
                d.partd,
                d.buyin,
                COUNT(*) AS n_adm__total,
                SUM(d.ffs_ind) AS n_adm__ffs,
                SUM(d.age_65plus_ind) AS n_adm__65plus,
                SUM(d.ffs65plus_ind) AS n_adm__ffs65plus,
                SUM(d.disabled_ind) AS n_adm__disabled,
                SUM(d.sample_20pct_ind) AS n_adm__sample20pct
            FROM read_parquet('{admissions_prefix}_{year}.parquet') AS i
            INNER JOIN denom AS d
                ON i.bene_id = d.bene_id
            GROUP BY d.county, d.state, d.year, d.age_grp, d.sex, d.race, d.race_rti, d.dual, d.hmo, d.buyin, partd
        ),
        unique_county AS (
            SELECT county,state,year
            FROM read_parquet('{unique_county_prefix}_{year}.parquet')
            UNION
            SELECT DISTINCT county,state,year
            FROM read_parquet('{denom_prefix}_{year}.parquet')
        )
        SELECT
            uc.county,
            uc.state,
            uc.year,
            s.age_grp,
            s.sex,
            s.race,
            s.race_rti,
            s.dual,
            s.hmo,
            s.partd,
            s.buyin,
            COALESCE(b.n_bene__total, 0) AS n_bene__total,
            COALESCE(b.n_bene__ffs, 0) AS n_bene__ffs,
            COALESCE(b.n_bene__65plus, 0) AS n_bene__65plus,
            COALESCE(b.n_bene__ffs65plus, 0) AS n_bene__ffs65plus,
            COALESCE(b.n_bene__disabled, 0) AS n_bene__disabled,
            COALESCE(b.n_bene__sample20pct, 0)AS n_bene__sample20pct,
            COALESCE(a.n_adm__total, 0) AS n_adm__total,
            COALESCE(a.n_adm__ffs, 0) AS n_adm__ffs,
            COALESCE(a.n_adm__65plus, 0) AS n_adm__65plus,
            COALESCE(a.n_adm__ffs65plus, 0) AS n_adm__ffs65plus,
            COALESCE(a.n_adm__disabled, 0) AS n_adm__disabled,
            COALESCE(a.n_adm__sample20pct, 0)AS n_adm__sample20pct
        FROM unique_county AS uc
        CROSS JOIN all_strata AS s
        LEFT JOIN bene_counts AS b
            ON uc.county = b.county
            AND uc.state = b.state
            AND uc.year = b.year
            AND s.age_grp = b.age_grp
            AND s.sex = b.sex
            AND s.race = b.race
            AND s.race_rti = b.race_rti
            AND s.dual IS NOT DISTINCT FROM b.dual
            AND s.hmo = b.hmo
            AND s.buyin = b.buyin
            AND s.partd IS NOT DISTINCT FROM b.partd
        LEFT JOIN adm_counts AS a
            ON uc.county = a.county
            AND uc.state = a.state
            AND uc.year = a.year
            AND s.age_grp = a.age_grp
            AND s.sex = a.sex
            AND s.race = a.race
            AND s.race_rti = a.race_rti
            AND s.dual IS NOT DISTINCT FROM a.dual
            AND s.hmo = a.hmo
            AND s.buyin = a.buyin
            AND s.partd IS NOT DISTINCT FROM a.partd
    """


def get_county_strat_counts_daily(denom_prefix, admissions_prefix, unique_county_prefix, year):
    return f"""
        WITH unique_county AS (
            SELECT county,state
            FROM read_parquet('{unique_county_prefix}_{year}.parquet')
            UNION
            SELECT DISTINCT county,state
            FROM read_parquet('{denom_prefix}_{year}.parquet')
        ),
        denom AS (
            SELECT
                bene_id,
                county,
                state,
                CASE
                    WHEN age_dob < 65 THEN '<65'
                    WHEN age_dob BETWEEN 65 AND 74 THEN '[65,74]'
                    WHEN age_dob BETWEEN 75 AND 84 THEN '[75,84]'
                    WHEN age_dob BETWEEN 85 AND 94 THEN '[85,94]'
                    WHEN age_dob BETWEEN 95 AND 104 THEN '[95,104]'
                    WHEN age_dob BETWEEN 105 AND 115 THEN '[105,115]'
                    ELSE NULL
                END AS age_grp,
                sex,
                race,
                race_rti,
                dual,
                hmo,
                partd,
                buyin,
                ffs_ind,
                age_65plus_ind,
                ffs65plus_ind,
                disabled_ind,
                sample_20pct_ind
            FROM read_parquet('{denom_prefix}_{year}.parquet')
        ),
        annual_bene AS (
            SELECT
                county,
                state,
                age_grp,
                sex,
                race,
                race_rti,
                dual,
                hmo,
                partd,
                buyin,
                COUNT(bene_id) AS n_bene__total,
                SUM(ffs_ind) AS n_bene__ffs,
                SUM(age_65plus_ind) AS n_bene__65plus,
                SUM(ffs65plus_ind) AS n_bene__ffs65plus,
                SUM(disabled_ind) AS n_bene__disabled,
                SUM(sample_20pct_ind) AS n_bene__sample20pct
            FROM denom
            GROUP BY
                county, state, age_grp, sex, race,
                race_rti, dual, hmo, buyin, partd
        ),
        daily_adm AS (
            SELECT
                d.county,
                d.state,
                i.admission_date AS date,
                d.age_grp,
                d.sex,
                d.race,
                d.race_rti,
                d.dual,
                d.hmo,
                d.buyin,
                d.partd,
                COUNT(*) AS n_adm__total,
                SUM(d.ffs_ind) AS n_adm__ffs,
                SUM(d.age_65plus_ind) AS n_adm__65plus,
                SUM(d.ffs65plus_ind) AS n_adm__ffs65plus,
                SUM(d.disabled_ind) AS n_adm__disabled,
                SUM(d.sample_20pct_ind)AS n_adm__sample20pct
            FROM read_parquet('{admissions_prefix}_{year}.parquet') AS i
            INNER JOIN denom AS d
                ON i.bene_id = d.bene_id
            GROUP BY
                d.county, d.state, i.admission_date, d.age_grp,
                d.sex, d.race, d.race_rti, d.dual, d.hmo, d.buyin, d.partd
        )
        SELECT
            a.county,
            a.state,
            a.date,
            a.age_grp,
            a.sex,
            a.race,
            a.race_rti,
            a.dual,
            a.hmo,
            a.buyin,
            a.partd,
            COALESCE(b.n_bene__total, 0) AS n_bene__total,
            COALESCE(b.n_bene__ffs, 0) AS n_bene__ffs,
            COALESCE(b.n_bene__65plus, 0) AS n_bene__65plus,
            COALESCE(b.n_bene__ffs65plus, 0) AS n_bene__ffs65plus,
            COALESCE(b.n_bene__disabled, 0) AS n_bene__disabled,
            COALESCE(b.n_bene__sample20pct, 0)AS n_bene__sample20pct,
            COALESCE(a.n_adm__total, 0) AS n_adm__total,
            COALESCE(a.n_adm__ffs, 0) AS n_adm__ffs,
            COALESCE(a.n_adm__65plus, 0) AS n_adm__65plus,
            COALESCE(a.n_adm__ffs65plus, 0) AS n_adm__ffs65plus,
            COALESCE(a.n_adm__disabled, 0) AS n_adm__disabled,
            COALESCE(a.n_adm__sample20pct, 0)AS n_adm__sample20pct
        FROM daily_adm AS a
        INNER JOIN unique_county AS uc
            ON a.county = uc.county
            AND a.state = uc.state
        LEFT JOIN annual_bene AS b
            ON a.county = b.county
            AND a.state = b.state
            AND a.age_grp = b.age_grp
            AND a.sex = b.sex
            AND a.race = b.race
            AND a.race_rti = b.race_rti
            AND a.dual IS NOT DISTINCT FROM b.dual
            AND a.hmo = b.hmo
            AND a.buyin = b.buyin
            AND a.partd IS NOT DISTINCT FROM b.partd
    """


def create_all_strata(conn):
    conn.execute("""
        CREATE OR REPLACE TEMP TABLE all_strata AS
        SELECT *
        FROM (VALUES
          ('<65'), ('[65,74]'), ('[75,84]'), ('[85,94]'), ('[95,104]'), ('[105,115]')
        ) AS age(age_grp)
        CROSS JOIN (VALUES ('0'), ('1'), ('2')) AS sexes(sex)
        CROSS JOIN (VALUES ('0'), ('1'), ('2'), ('3'), ('4'), ('5'), ('6')) AS races(race)
        CROSS JOIN (VALUES ('0'), ('1'), ('2'), ('3'), ('4'), ('5'), ('6')) AS races_rti(race_rti)
        CROSS JOIN (VALUES (0), (1), (NULL)) AS duals(dual)
        CROSS JOIN (VALUES (0), (1)) AS buyins(buyin)
        CROSS JOIN (VALUES (0), (1)) AS hmos(hmo)
        CROSS JOIN (VALUES (0), (1),(NULL)) AS partds(partd)
    """)

@hydra.main(config_path="../conf", config_name="config", version_base=None)
def main(cfg: DictConfig):

    year = int(cfg.run.year)
    temporal_frequency = cfg.run.temporal_frequency
    output_file = cfg.run.get("output_file")

    denom_prefix = f"{cfg.datapaths.dirs.input.denom}/denom"
    admissions_prefix = f"{cfg.datapaths.dirs.output.admissions}/admissions"

    unique_county_prefix = (
        f"{cfg.datapaths.dirs.input.us_geoboundaries__census}"
        "/us_uniqueid__census/county_yearly/"
        "us_uniqueid__census__county_yearly_"
    )

    if not output_file:
        if temporal_frequency == "yearly":
            output_file = os.path.join(
                cfg.datapaths.dirs.output.county.yearly,
                f"strat_counts_{year}.parquet")
        elif temporal_frequency == "daily":
            output_file = os.path.join(
                cfg.datapaths.dirs.output.county.daily,
                f"strat_sparse_counts_{year}.parquet")
        else:
            raise ValueError(
                f"Unsupported temporal_frequency: {temporal_frequency}")

    conn = duckdb.connect(f"duckpond_county_{year}_{temporal_frequency}.db")

    LOGGER.info(f"## Preparing {temporal_frequency} county strat counts ----")

    if temporal_frequency == "yearly":
        create_all_strata(conn)
        query = get_county_strat_counts_yearly(denom_prefix, admissions_prefix, unique_county_prefix, year)
    elif temporal_frequency == "daily":
        query = get_county_strat_counts_daily(denom_prefix, admissions_prefix, unique_county_prefix, year)
    else:
        raise ValueError(
            f"Unsupported temporal_frequency: {temporal_frequency}")

    conn.execute(f"CREATE TABLE county_strat_counts AS {query}")
    county_strat_counts = conn.table("county_strat_counts")

    LOGGER.info(f"county_strat_counts rows: "f"{county_strat_counts.count('*').fetchone()}")
    LOGGER.info(f"county_strat_counts head: "f"{county_strat_counts.limit(5).fetchdf()}")
    county_strat_counts.write_parquet(output_file)
    LOGGER.info(f"Output file written to {output_file}")
    conn.close()


if __name__ == "__main__":
    main()