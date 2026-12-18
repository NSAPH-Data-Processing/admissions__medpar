import duckdb
import logging
import os 
from omegaconf import DictConfig
import hydra

LOGGER = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s"
)

def get_zcta_strat_counts_yearly(denom_prefix, admissions_prefix, unique_zcta_prefix, year):
    return f"""
        WITH denom AS (
            SELECT
                bene_id,
                year,
                zcta,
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
            FROM '{denom_prefix}_{year}.parquet'
        ),
        bene_counts AS (
            SELECT
                zcta,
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
            GROUP BY zcta, year, age_grp, sex, race, race_rti, dual, hmo, buyin, partd
        ),
        adm_counts AS (
            SELECT 
                d.zcta,
                d.year,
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
                SUM(d.sample_20pct_ind) AS n_adm__sample20pct
            FROM read_parquet('{admissions_prefix}_{year}.parquet') AS i
            INNER JOIN denom AS d
                ON i.bene_id = d.bene_id
            GROUP BY
                d.zcta, d.year, d.age_grp, d.sex, d.race, d.race_rti, d.dual, d.hmo, d.buyin, d.partd
        ),
        unique_zcta AS (
            SELECT zcta, year
            FROM '{unique_zcta_prefix}_{year}.parquet'
        )
        SELECT
            uz.zcta,
            uz.year,
            s.age_grp,
            s.sex,
            s.race,
            s.race_rti,
            s.dual,
            s.hmo,
            s.buyin,
            s.partd,
            COALESCE(b.n_bene__total, 0) AS n_bene__total,
            COALESCE(b.n_bene__ffs, 0) AS n_bene__ffs,
            COALESCE(b.n_bene__65plus, 0)AS n_bene__65plus,
            COALESCE(b.n_bene__ffs65plus, 0)AS n_bene__ffs65plus,
            COALESCE(b.n_bene__disabled, 0)AS n_bene__disabled,
            COALESCE(b.n_bene__sample20pct, 0)AS n_bene__sample20pct,
            COALESCE(a.n_adm__total, 0) AS n_adm__total,
            COALESCE(a.n_adm__ffs, 0) AS n_adm__ffs,
            COALESCE(a.n_adm__65plus, 0) AS n_adm__65plus,
            COALESCE(a.n_adm__ffs65plus, 0) AS n_adm__ffs65plus,
            COALESCE(a.n_adm__disabled, 0) AS n_adm__disabled,
            COALESCE(a.n_adm__sample20pct, 0)AS n_adm__sample20pct
        FROM unique_zcta uz
        CROSS JOIN all_strata s
        LEFT JOIN bene_counts AS b
            ON uz.zcta = b.zcta
            AND uz.year = b.year
            AND s.age_grp = b.age_grp
            AND s.sex = b.sex
            AND s.race = b.race
            AND s.race_rti = b.race_rti
            AND s.dual IS NOT DISTINCT FROM b.dual
            AND s.hmo = b.hmo
            AND s.buyin = b.buyin
            AND s.partd IS NOT DISTINCT FROM b.partd
        LEFT JOIN adm_counts AS a
            ON uz.zcta = a.zcta
            AND uz.year = a.year
            AND s.age_grp = a.age_grp
            AND s.sex = a.sex
            AND s.race = a.race
            AND s.race_rti = a.race_rti
            AND s.dual IS NOT DISTINCT FROM a.dual
            AND s.hmo = a.hmo
            AND s.buyin = a.buyin
            AND s.partd IS NOT DISTINCT FROM a.partd
    """

def get_zcta_strat_counts_daily(denom_prefix, admissions_prefix, unique_zcta_prefix, year):
    return f"""
        WITH unique_zcta AS (
            SELECT zcta
            FROM '{unique_zcta_prefix}_{year}.parquet'
        ),
        denom AS (
            SELECT
                bene_id,
                zcta,
                dod,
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
            FROM '{denom_prefix}_{year}.parquet'
        ),
        annual_bene AS (
            SELECT
                zcta,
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
            GROUP BY zcta,age_grp,sex,race,race_rti,dual,hmo,buyin, partd
        ),
        daily_adm AS (
            SELECT
                d.zcta,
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
            GROUP BY d.zcta, i.admission_date, d.age_grp, d.sex, d.race, d.race_rti, d.dual, d.hmo, d.buyin, d.partd
        )
        SELECT
            a.zcta,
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
        INNER JOIN unique_zcta AS uz
            ON uz.zcta = a.zcta
        LEFT JOIN annual_bene AS b
            ON a.zcta = b.zcta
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

    if not output_file:
        if temporal_frequency == "yearly":
            output_file = os.path.join(
                cfg.datapaths.dirs.output.zcta.yearly,
                f"strat_counts_{year}.parquet",
            )
        elif temporal_frequency == "daily":
            output_file = os.path.join(
                cfg.datapaths.dirs.output.zcta.daily,
                f"strat_sparse_counts_{year}.parquet",
            )
        else:
            raise ValueError(f"Unsupported temporal_frequency: {temporal_frequency}")

    denom_prefix = f"{cfg.datapaths.dirs.input.denom}/denom"
    admissions_prefix = f"{cfg.datapaths.dirs.output.admissions}/admissions"
    unique_zcta_prefix = (
        f"{cfg.datapaths.dirs.input.us_geoboundaries__census}"
        "/us_uniqueid__census/zcta_yearly/us_uniqueid__census__zcta_yearly_"
    )

    conn = duckdb.connect(f"duckpond_zcta_{year}_{temporal_frequency}.db")

    LOGGER.info(f"## Preparing {temporal_frequency} strat counts ----")

    if temporal_frequency == "yearly":
        create_all_strata(conn)
        query = get_zcta_strat_counts_yearly(denom_prefix, admissions_prefix, unique_zcta_prefix, year)
    elif temporal_frequency == "daily":
        query = get_zcta_strat_counts_daily(denom_prefix, admissions_prefix, unique_zcta_prefix, year)
    else:
        raise ValueError(f"Unsupported temporal_frequency: {temporal_frequency}")

    conn.execute(f"CREATE TABLE zcta_strat_counts AS {query}")
    zcta_strat_counts = conn.table("zcta_strat_counts")

    LOGGER.info(f"zcta_strat_counts rows: {zcta_strat_counts.count('*').fetchone()}")
    LOGGER.info(f"zcta_strat_counts head: {zcta_strat_counts.limit(5).fetchdf()}")

    zcta_strat_counts.write_parquet(output_file)
    LOGGER.info(f"Output file written to {output_file}")

    conn.close()

if __name__ == "__main__":
    main()