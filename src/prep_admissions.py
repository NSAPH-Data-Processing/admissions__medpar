import duckdb
import logging
from omegaconf import DictConfig
import hydra

LOGGER = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

def get_adm(adm_file):
    LOGGER.info("## Fetch admissions ----")
    query = f"""
        WITH admissions AS (
                SELECT *
                FROM read_parquet('{adm_file}')
                -- drop any admissions before year 2000
                WHERE EXTRACT(YEAR FROM admission_date) >= 2000
        ),
        prep_admissions AS (
            SELECT 
                bene_id,
                md5(
                    bene_id || '_' ||
                    admission_date::VARCHAR || '_' ||
                    COALESCE(discharge_date::VARCHAR, 'NULL')
                ) AS adm_id,
                EXTRACT(YEAR FROM admission_date)::INTEGER AS year,
                admission_date,
                DAYOFWEEK(admission_date) + 1 AS adm_day_of_week, 
                admsn_type_cd,
                -- ResDAC documents 1-9 and A-G as valid codes; CMS specifies that
                -- anomalous code '0' should be translated to '9' ("information not available").
                CASE
                    WHEN src_admsn_cd IS NULL
                    OR src_admsn_cd NOT IN ('1','2','3','4','5','6','7','8','9','A','B','C','D','E','F','G') THEN '9'
                    ELSE src_admsn_cd
                END AS src_admsn_cd,
                ss_ls_snf_cd,
                discharge_date,
                dschrgcd,
                -- Standardize discharge-destination codes stored in different source formats
                -- across MedPAR years (e.g., '01'/'1.0' -> '1', '64.0' -> '64').
                CAST(
                    TRY_CAST(
                        TRY_CAST(dschrg_dstntn_cd AS DOUBLE) AS INTEGER
                    ) AS VARCHAR
                ) AS dschrg_dstntn_cd,
                diagnoses[1] AS primary_diagnosis,
                diagnoses,
                CASE
                    WHEN discharge_date < DATE '2015-10-01'
                         AND diagnoses[1] BETWEEN '001' AND '799'
                        THEN 1
                    WHEN discharge_date >= DATE '2015-10-01'
                         AND diagnoses[1] BETWEEN 'A00' AND 'R99'
                        THEN 1
                    ELSE 0
                END AS non_external_primary,
                ARRAY_APPLY(
                    diagnoses,
                    diag -> CASE
                        WHEN discharge_date < DATE '2015-10-01'
                             AND diag BETWEEN '001' AND '799'
                            THEN 1
                        WHEN discharge_date >= DATE '2015-10-01'
                             AND diag BETWEEN 'A00' AND 'R99'
                            THEN 1
                        ELSE 0
                    END
                ) AS non_external_all,
                los_day_cnt,
                drg_price_amt,
                drg_outlier_pmt_amt,
                pass_thru_amt,
                mdcr_pmt_amt,
                bene_blood_ddctbl_amt,
                bene_prmry_pyr_amt,
                bene_ip_ddctbl_amt,
                bene_pta_coinsrnc_amt
            FROM admissions
        )
        SELECT *
        FROM prep_admissions
    """
    return query

@hydra.main(version_base=None, config_path="../conf", config_name="config")
def main(cfg: DictConfig):
    adm_file = f"{cfg.datapaths.dirs.input.cleaned_admissions}/admissions_2000_2022_clean.parquet"

    conn = duckdb.connect()

    LOGGER.info("## Preparing admissions ----")
    query = get_adm(adm_file)
    conn.execute(f"CREATE OR REPLACE TABLE admissions AS {query}")
    admissions = conn.table("admissions")

    LOGGER.info(f"admissions rows: {admissions.count('*').fetchone()[0]}")
    LOGGER.info(f"admissions head: \n{admissions.limit(5).fetchdf()}")

    years = [
        int(row[0])
        for row in conn.execute(
            """
            SELECT DISTINCT year
            FROM admissions
            ORDER BY year
            """
        ).fetchall()
    ]

    for year in years:
        output_file = f"{cfg.datapaths.dirs.intermediate}/admissions_{year}.parquet"

        LOGGER.info(f"## Writing output for {year} ----")
        conn.execute(
            f"""
            COPY (
                SELECT *
                FROM admissions
                WHERE year = {year}
            ) TO '{output_file}' (FORMAT PARQUET)
            """
        )
        LOGGER.info(f"##output file written to {output_file}")

    conn.close()


if __name__ == "__main__":
    main()
