#!/bin/bash
#SBATCH -p dominici-xl # partition (queue)
#SBATCH -c 3 # number of cores per job in the array
#SBATCH --mem 196GB # total memory in the array
#SBATCH -t 0-01:00 # time (D-HH:MM)
#SBATCH -o logs/slurm/prep_admissions_%A_%a.out
#SBATCH -e logs/slurm/prep_admissions_%A_%a.err

mkdir -p logs/slurm logs/hydra/prep_admissions

source null
micromamba activate nsaph_data_cms_data_prep


python src/prep_admissions.py \
  hydra.run.dir=logs/hydra/prep_admissions
