"""
MedPAR Pipeline - Snakemake Workflow
"""

# Imports 
import os
from hydra import compose, initialize_config_dir
from omegaconf import OmegaConf

# Load Hydra configuration
config_dir = os.path.join(os.getcwd(), "conf")
with initialize_config_dir(version_base=None, config_dir=config_dir):
    cfg = compose(config_name="config")

run_cfg = OmegaConf.to_container(cfg.run, resolve=True)

# Helper: ensure value is always a list
def ensure_list(x):
    if x is None:
        return []
    return x if isinstance(x, list) else [x]

# Determine years to process
if config.get("year") is not None:
    years = [int(config["year"])]

elif run_cfg.get("year") is not None:
    years = [int(y) for y in ensure_list(run_cfg["year"])]

elif run_cfg.get("years"):
    years = [int(y) for y in ensure_list(run_cfg["years"])]

else:
    years = list(
        range(
            int(run_cfg["year_start"]),
            int(run_cfg["year_end"]) + 1
        )
    )

# Determine temporal frequencies and geoboundaries
frequencies = ensure_list(run_cfg.get("temporal_frequency"))
geoboundaries = ensure_list(run_cfg.get("geoboundaries"))

# Paths from config
input_denom_dir = cfg.datapaths.dirs.input.denom
input_admissions_dir = cfg.datapaths.dirs.input.cleaned_admissions
us_geoboundaries_dir = cfg.datapaths.dirs.input.us_geoboundaries__census

intermediate_admissions_dir = cfg.datapaths.dirs.intermediate

output_dirs = cfg.datapaths.dirs.output
output_admissions_dir = cfg.datapaths.dirs.output.admissions
zcta_yearly_dir = cfg.datapaths.dirs.output.zcta.yearly
zcta_daily_dir = cfg.datapaths.dirs.output.zcta.daily
county_yearly_dir = cfg.datapaths.dirs.output.county.yearly
county_daily_dir = cfg.datapaths.dirs.output.county.daily

log_dir = os.path.join(os.getcwd(), "logs", "rules")
os.makedirs(log_dir, exist_ok=True)

admissions_intermediate = expand(os.path.join(intermediate_admissions_dir, "admissions_{year}.parquet"),year=years)
admissions_outputs = expand(os.path.join(output_admissions_dir, "admissions_{year}.parquet"),year=years)


aggregate_outputs = []

for year in years:
    for geo in geoboundaries:
        for freq in frequencies:
            out_dir = getattr(getattr(output_dirs, geo), freq)
            aggregate_outputs.append(
                os.path.join(out_dir, f"counts_{year}.parquet")
            )
            strat_name = (
                f"strat_counts_{year}.parquet"
                if freq == "yearly"
                else f"strat_sparse_counts_{year}.parquet"
            )
            aggregate_outputs.append(
                os.path.join(out_dir, strat_name)
            )
            aggregate_outputs.append(
                os.path.join(out_dir, f"denom_covars_{year}.parquet")
            )


rule all:
    input:
        admissions_outputs,
        aggregate_outputs


# rule prep_admissions:
#    input:
#        admissions=os.path.join(input_admissions_dir, "admissions_2000_2022_clean.parquet"),
#    output: 
#        expand(os.path.join(intermediate_admissions_dir, "admissions_{year}.parquet"),year=years)
#    log:
#        os.path.join(log_dir, "prep_admissions.log")
#    shell:
#        """
#        python src/prep_admissions.py \
#            datapaths.dirs.input.cleaned_admissions={input_admissions_dir} \
#            datapaths.dirs.intermediate={intermediate_admissions_dir} \
#            &> {log}
#        """

rule admissions:
    input:
        source=os.path.join(intermediate_admissions_dir, "admissions_{year}.parquet"),
        denom=os.path.join(input_denom_dir, "denom_{year}.parquet"),
    output:
        admissions=os.path.join(output_admissions_dir, "admissions_{year}.parquet"),
    log:
        os.path.join(log_dir, "admissions_{year}.log")
    shell:
        """
        python src/admissions.py \
            run.year={wildcards.year} \
            datapaths.dirs.intermediate={intermediate_admissions_dir} \
            datapaths.dirs.input.denom={input_denom_dir} \
            datapaths.dirs.output.admissions={output_admissions_dir} \
            &> {log}
        """


rule zcta_counts_yearly:
    input:
        denom=os.path.join(input_denom_dir, "denom_{year}.parquet"),
        admissions=os.path.join(output_admissions_dir, "admissions_{year}.parquet"),
    output:
        out=os.path.join(zcta_yearly_dir, "counts_{year}.parquet"),
    log:
        os.path.join(log_dir, "zcta_counts_yearly_{year}.log")
    shell:
        """
        python src/zcta_counts.py \
            run.year={wildcards.year} \
            run.temporal_frequency=yearly \
            run.output_file={output.out} \
            datapaths.dirs.input.us_geoboundaries__census={us_geoboundaries_dir} \
            datapaths.dirs.input.denom={input_denom_dir} \
            datapaths.dirs.output.admissions={output_admissions_dir} \
            datapaths.dirs.output.zcta.yearly={zcta_yearly_dir} \
            &> {log}
        """


rule zcta_counts_daily:
    input:
        denom=os.path.join(input_denom_dir, "denom_{year}.parquet"),
        admissions=os.path.join(output_admissions_dir, "admissions_{year}.parquet"),
    output:
        out=os.path.join(zcta_daily_dir, "counts_{year}.parquet"),
    log:
        os.path.join(log_dir, "zcta_counts_daily_{year}.log")
    shell:
        """
        python src/zcta_counts.py \
            run.year={wildcards.year} \
            run.temporal_frequency=daily \
            run.output_file={output.out} \
            datapaths.dirs.input.us_geoboundaries__census={us_geoboundaries_dir} \
            datapaths.dirs.input.denom={input_denom_dir} \
            datapaths.dirs.output.admissions={output_admissions_dir} \
            datapaths.dirs.output.zcta.daily={zcta_daily_dir} \
            &> {log}
        """


rule zcta_strat_counts_yearly:
    input:
        denom=os.path.join(input_denom_dir, "denom_{year}.parquet"),
        admissions=os.path.join(output_admissions_dir, "admissions_{year}.parquet"),
    output:
        out=os.path.join(zcta_yearly_dir, "strat_counts_{year}.parquet"),
    log:
        os.path.join(log_dir, "zcta_strat_counts_yearly_{year}.log")
    shell:
        """
        python src/zcta_strat_counts.py \
            run.year={wildcards.year} \
            run.temporal_frequency=yearly \
            run.output_file={output.out} \
            datapaths.dirs.input.us_geoboundaries__census={us_geoboundaries_dir} \
            datapaths.dirs.input.denom={input_denom_dir} \
            datapaths.dirs.output.admissions={output_admissions_dir} \
            datapaths.dirs.output.zcta.yearly={zcta_yearly_dir} \
            &> {log}
        rm -f duckpond_zcta_{wildcards.year}_yearly.db
        """


rule zcta_strat_counts_daily:
    input:
        denom=os.path.join(input_denom_dir, "denom_{year}.parquet"),
        admissions=os.path.join(output_admissions_dir, "admissions_{year}.parquet"),
    output:
        out=os.path.join(zcta_daily_dir, "strat_sparse_counts_{year}.parquet"),
    log:
        os.path.join(log_dir, "zcta_strat_counts_daily_{year}.log")
    shell:
        """
        python src/zcta_strat_counts.py \
            run.year={wildcards.year} \
            run.temporal_frequency=daily \
            run.output_file={output.out} \
            datapaths.dirs.input.us_geoboundaries__census={us_geoboundaries_dir} \
            datapaths.dirs.input.denom={input_denom_dir} \
            datapaths.dirs.output.admissions={output_admissions_dir} \
            datapaths.dirs.output.zcta.daily={zcta_daily_dir} \
            &> {log}
        rm -f duckpond_zcta_{wildcards.year}_daily.db
        """

rule zcta_denom_covars_yearly:
    input:
        denom=os.path.join(input_denom_dir, "denom_{year}.parquet"),
        admissions=os.path.join(output_admissions_dir, "admissions_{year}.parquet"),
    output:
        out=os.path.join(zcta_yearly_dir, "denom_covars_{year}.parquet")
    log:
        os.path.join(log_dir, "zcta_denom_covars_yearly_{year}.log")
    shell:
        """
        python src/zcta_denom_covars.py \
            run.year={wildcards.year} \
            run.temporal_frequency=yearly \
            datapaths.dirs.input.denom={input_denom_dir} \
            datapaths.dirs.output.admissions={output_admissions_dir} \
            datapaths.dirs.output.zcta.yearly={zcta_yearly_dir} \
            &> {log}
        """

rule zcta_denom_covars_daily:
    input:
        denom=os.path.join(input_denom_dir, "denom_{year}.parquet"),
        admissions=os.path.join(output_admissions_dir, "admissions_{year}.parquet"),
    output:
        out=os.path.join(zcta_daily_dir, "denom_covars_{year}.parquet")
    log:
        os.path.join(log_dir, "zcta_denom_covars_daily_{year}.log")
    shell:
        """
        python src/zcta_denom_covars.py \
            run.year={wildcards.year} \
            run.temporal_frequency=daily \
            datapaths.dirs.input.denom={input_denom_dir} \
            datapaths.dirs.output.admissions={output_admissions_dir} \
            datapaths.dirs.output.zcta.daily={zcta_daily_dir} \
            &> {log}
        """

rule county_counts_yearly:
    input:
        denom=os.path.join(input_denom_dir, "denom_{year}.parquet"),
        admissions=os.path.join(output_admissions_dir, "admissions_{year}.parquet"),
    output:
        out=os.path.join(county_yearly_dir, "counts_{year}.parquet"),
    log:
        os.path.join(log_dir, "county_counts_yearly_{year}.log")
    shell:
        """
        python src/county_counts.py \
            run.year={wildcards.year} \
            run.temporal_frequency=yearly \
            run.output_file={output.out} \
            datapaths.dirs.input.us_geoboundaries__census={us_geoboundaries_dir} \
            datapaths.dirs.input.denom={input_denom_dir} \
            datapaths.dirs.output.admissions={output_admissions_dir} \
            datapaths.dirs.output.county.yearly={county_yearly_dir} \
            &> {log}
        """


rule county_counts_daily:
    input:
        denom=os.path.join(input_denom_dir, "denom_{year}.parquet"),
        admissions=os.path.join(output_admissions_dir, "admissions_{year}.parquet"),
    output:
        out=os.path.join(county_daily_dir, "counts_{year}.parquet"),
    log:
        os.path.join(log_dir, "county_counts_daily_{year}.log")
    shell:
        """
        python src/county_counts.py \
            run.year={wildcards.year} \
            run.temporal_frequency=daily \
            run.output_file={output.out} \
            datapaths.dirs.input.us_geoboundaries__census={us_geoboundaries_dir} \
            datapaths.dirs.input.denom={input_denom_dir} \
            datapaths.dirs.output.admissions={output_admissions_dir} \
            datapaths.dirs.output.county.daily={county_daily_dir} \
            &> {log}
        """

rule county_strat_counts_yearly:
    input:
        denom=os.path.join(input_denom_dir, "denom_{year}.parquet"),
        admissions=os.path.join(output_admissions_dir, "admissions_{year}.parquet"),
    output:
        out=os.path.join(county_yearly_dir, "strat_counts_{year}.parquet"),
    log:
        os.path.join(log_dir, "county_strat_counts_yearly_{year}.log")
    shell:
        """
        python src/county_strat_counts.py \
            run.year={wildcards.year} \
            run.temporal_frequency=yearly \
            run.output_file={output.out} \
            datapaths.dirs.input.us_geoboundaries__census={us_geoboundaries_dir} \
            datapaths.dirs.input.denom={input_denom_dir} \
            datapaths.dirs.output.admissions={output_admissions_dir} \
            datapaths.dirs.output.county.yearly={county_yearly_dir} \
            &> {log}
        rm -f duckpond_county_{wildcards.year}_yearly.db
        """

rule county_strat_counts_daily:
    input:
        denom=os.path.join(input_denom_dir, "denom_{year}.parquet"),
        admissions=os.path.join(output_admissions_dir, "admissions_{year}.parquet"),
    output:
        out=os.path.join(county_daily_dir, "strat_sparse_counts_{year}.parquet"),
    log:
        os.path.join(log_dir, "county_strat_counts_daily_{year}.log")
    shell:
        """
        python src/county_strat_counts.py \
            run.year={wildcards.year} \
            run.temporal_frequency=daily \
            run.output_file={output.out} \
            datapaths.dirs.input.us_geoboundaries__census={us_geoboundaries_dir} \
            datapaths.dirs.input.denom={input_denom_dir} \
            datapaths.dirs.output.admissions={output_admissions_dir} \
            datapaths.dirs.output.county.daily={county_daily_dir} \
            &> {log}
        rm -f duckpond_county_{wildcards.year}_daily.db
        """

rule county_denom_covars_yearly:
    input:
        denom=os.path.join(input_denom_dir, "denom_{year}.parquet"),
        admissions=os.path.join(output_admissions_dir, "admissions_{year}.parquet"),
    output:
        out=os.path.join(county_yearly_dir, "denom_covars_{year}.parquet")
    log:
        os.path.join(log_dir, "county_denom_covars_yearly_{year}.log")
    shell:
        """
        python src/county_denom_covars.py \
            run.year={wildcards.year} \
            run.temporal_frequency=yearly \
            datapaths.dirs.input.denom={input_denom_dir} \
            datapaths.dirs.output.admissions={output_admissions_dir} \
            datapaths.dirs.output.county.yearly={county_yearly_dir} \
            &> {log}
        """

rule county_denom_covars_daily:
    input:
        denom=os.path.join(input_denom_dir, "denom_{year}.parquet"),
        admissions=os.path.join(output_admissions_dir, "admissions_{year}.parquet"),
    output:
        out=os.path.join(county_daily_dir, "denom_covars_{year}.parquet")
    log:
        os.path.join(log_dir, "county_denom_covars_daily_{year}.log")
    shell:
        """
        python src/county_denom_covars.py \
            run.year={wildcards.year} \
            run.temporal_frequency=daily \
            datapaths.dirs.input.denom={input_denom_dir} \
            datapaths.dirs.output.admissions={output_admissions_dir} \
            datapaths.dirs.output.county.daily={county_daily_dir} \
            &> {log}
        """
