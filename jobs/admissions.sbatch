#!/bin/bash
#SBATCH -p dominici-xl # partition (queue)
#SBATCH -c 2 # number of cores per job in the array
#SBATCH --mem 32GB # total memory in the array
#SBATCH -t 0-00:30 # time (D-HH:MM)
#SBATCH --array=0-22
#SBATCH -o logs/slurm/admissions_%A_%a.out
#SBATCH -e logs/slurm/admissions_%A_%a.err

mkdir -p logs/slurm logs/hydra/admissions

source null 
micromamba activate nsaph_data_cms_data_prep

YEARS=($(seq 2000 2022))
YEAR=${YEARS[$SLURM_ARRAY_TASK_ID]}

python src/admissions.py \
  run.year=${YEAR} \
  hydra.run.dir=logs/hydra/admissions/${YEAR}