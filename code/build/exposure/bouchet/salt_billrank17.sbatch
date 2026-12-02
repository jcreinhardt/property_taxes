#!/bin/bash
#SBATCH -J salt17br
#SBATCH -o /home/jr2728/ptax_explore/salt17/billrank17_%j.out
# sbatch --account=pi_johng $(~/ptax_explore/jobsize.sh 01:00:00) --time=01:00:00 salt_billrank17.sbatch  (test: --export=ALL,NZIP=200)
module purge; module load R/4.4.2-gfbf-2024a R-bundle-CRAN/2024.11-foss-2024a
export R_LIBS_USER=/home/jr2728/R/4.4
cd ~/ptax_explore/salt17 && Rscript salt_billrank17.R
