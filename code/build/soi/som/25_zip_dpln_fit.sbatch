#!/bin/bash
#SBATCH -J zipfit
#SBATCH -p default_queue
#SBATCH --cpus-per-task=32
#SBATCH --mem=48G
#SBATCH --time=02:00:00
#SBATCH -o /home/jr2728/ptax_explore/logs/zipfit_%j.out
# dPlN fits of code/build/soi/25_zip_dpln_fit.R on SOM for the years in YEARS (2026-12-10: the laptop needs ~15 min per year on 10
# cores, SOM ~8 min per year on 32). Inputs: ~/ptax_repo/data/built/soi/zip_bins.csv.gz (scp from the laptop); outputs
# ~/ptax_repo/data/built/soi/zip_dpln_points/{fits,points}_{year}.* (scp back; the laptop then runs 25 with RESUME=1 for the summary).
#   YEARS=2011,2012 sbatch --export=ALL code/build/soi/som/25_zip_dpln_fit.sbatch   (not --export=ALL,YEARS=2011,2012: sbatch splits at the comma)
module purge; module load r/4.3.2-3hmj
export PTAX_ROOT=/home/jr2728/ptax_repo OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 NCORE=$SLURM_CPUS_PER_TASK RESUME=1
cd /home/jr2728/ptax_repo && Rscript code/build/soi/25_zip_dpln_fit.R && echo "=== done $(date)"
