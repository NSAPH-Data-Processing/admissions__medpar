#!/bin/bash
#SBATCH --job-name=admissions__medpar
#SBATCH --array=0-22
#SBATCH --cpus-per-task=2
#SBATCH --mem=108G    
#SBATCH --time=02:00:00
#SBATCH --partition=dominici-ultra
#SBATCH --output=logs/slurm-%j.out
#SBATCH --error=logs/slurm-%j.err

# Activate environment
source null
micromamba activate nsaph_data_cms_data_prep

# Convert array index 0-22 to year 2000-2022
YEAR=$((2000 + SLURM_ARRAY_TASK_ID))

# Run Snakemake
echo "======================================"
echo "Running Medicare year: ${YEAR}"
echo "SLURM Job ID: ${SLURM_JOB_ID}"
echo "======================================"

snakemake --unlock

snakemake \
    --cores 2 \
    --config year=${YEAR} \
    --rerun-incomplete