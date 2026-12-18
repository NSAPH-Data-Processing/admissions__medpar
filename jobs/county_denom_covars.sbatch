#!/bin/bash
#
#SBATCH -p dominici-large
#SBATCH -c 2
#SBATCH --mem=36GB
#SBATCH -t 0-02:00
#SBATCH --array=0-22
#SBATCH -o logs/slurm/county_denom_covars_%A_%a.out
#SBATCH -e logs/slurm/county_denom_covars_%A_%a.err

mkdir -p logs/slurm logs/hydra/zcta_denom_covars

YEARS=($(seq 2000 2022))
YEAR=${YEARS[$SLURM_ARRAY_TASK_ID]}

source null 
micromamba activate nsaph_data_cms_data_prep

echo "Running ZCTA denominator covariates for year=${YEAR}"

python src/county_denom_covars.py \
    run.year=${YEAR} \
    hydra.run.dir=logs/hydra/county_denom_covars/${YEAR}