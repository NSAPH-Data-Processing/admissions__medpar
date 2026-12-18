#!/bin/bash
#SBATCH -p dominici-large # partition (queue)
#SBATCH -c 2 # number of cores per job in the array
#SBATCH --mem 24GB # total memory in the array
#SBATCH -t 0-02:00 # time (D-HH:MM)
#SBATCH --array=0-45
#SBATCH -o logs/slurm/county_strat_counts_%A_%a.out
#SBATCH -e logs/slurm/county_strat_counts_%A_%a.err

mkdir -p logs/slurm logs/hydra/county_strat_counts

source null 
micromamba activate nsaph_data_cms_data_prep

YEARS=($(seq 2000 2022))
FREQS=(yearly daily)

YEAR_IDX=$(( SLURM_ARRAY_TASK_ID / 2 ))
FREQ_IDX=$(( SLURM_ARRAY_TASK_ID % 2 ))

YEAR=${YEARS[$YEAR_IDX]}
FREQ=${FREQS[$FREQ_IDX]}

echo "Running for year=$YEAR, freq=$FREQ"

python src/county_strat_counts.py \
  run.year=${YEAR} \
  run.temporal_frequency=${FREQ} \
  hydra.run.dir=logs/hydra/county_counts/${YEAR}_${FREQ}


# cleanup DuckDB file
rm -f duckpond_county_${YEAR}_${FREQ}.db
