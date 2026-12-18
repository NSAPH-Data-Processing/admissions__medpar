import duckdb
import logging
from omegaconf import DictConfig
import hydra

LOGGER = logging.getLogger(__name__)
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)

def get_admissions_query(admissions_prefix, denom_prefix, year):
    LOGGER.info("## Preparing query----")
    query = f"""
        SELECT 
            denom.bene_id,
            admissions.year,
            denom.ffs_ind,
            denom.age_65plus_ind,
            denom.ffs65plus_ind,
            denom.disabled_ind,
            denom.sample_20pct_ind,
            admissions.adm_id,
            admissions.admission_date,
            admissions.discharge_date,
            admissions.adm_day_of_week,
            admissions.ss_ls_snf_cd,
            admissions.dschrgcd,
            admissions.dschrg_dstntn_cd,
            admissions.admsn_type_cd,
            admissions.src_admsn_cd,
            admissions.primary_diagnosis,
            admissions.diagnoses,
            admissions.non_external_primary,
            admissions.non_external_all,
            admissions.los_day_cnt,
            admissions.drg_price_amt,
            admissions.drg_outlier_pmt_amt,
            admissions.pass_thru_amt,
            admissions.mdcr_pmt_amt,
            admissions.bene_blood_ddctbl_amt,
            admissions.bene_prmry_pyr_amt,
            admissions.bene_ip_ddctbl_amt,
            admissions.bene_pta_coinsrnc_amt         
        FROM '{admissions_prefix}_{year}.parquet' as admissions
        INNER JOIN '{denom_prefix}_{year}.parquet' as denom
        ON admissions.bene_id = denom.bene_id
        WHERE admissions.year IS NOT NULL
    """
    return query

def write_query_to_parquet(conn, query, output_file):
    conn.execute(f"CREATE OR REPLACE TABLE admissions AS {query}")
    admissions = conn.table("admissions")

    LOGGER.info(f"admissions rows: {admissions.count('*').fetchone()[0]}")
    LOGGER.info(f"admissions head: \n{admissions.limit(5).fetchdf()}")

    LOGGER.info("## Writing output ----")
    admissions.write_parquet(output_file)
    LOGGER.info(f"##output file written to {output_file}")

@hydra.main(version_base=None, config_path="../conf", config_name="config")
def main(cfg: DictConfig):
    year = int(cfg.run.year)
    denom_prefix = f"{cfg.datapaths.dirs.input.denom}/denom"
    admissions_prefix = f"{cfg.datapaths.dirs.intermediate}/admissions"

    conn = duckdb.connect()

    LOGGER.info("## Preparing admissions ----")
    output_file = f"{cfg.datapaths.dirs.output.admissions}/admissions_{year}.parquet"
    query = get_admissions_query(admissions_prefix, denom_prefix, year)
    write_query_to_parquet(conn, query, output_file)

    conn.close()


if __name__ == "__main__":
    main()
