#!/bin/bash
#SBATCH -J salt17par
#SBATCH -o /home/jr2728/ptax_explore/salt17/parcels17_%j.out
# sbatch --account=pi_johng $(~/ptax_explore/jobsize.sh 03:00:00) --time=02:00:00 salt_parcels17.sbatch
module purge; module load R/4.4.2-gfbf-2024a R-bundle-CRAN/2024.11-foss-2024a
export R_LIBS_USER=/home/jr2728/R/4.4 DT_THREADS=4
cd ~/ptax_explore/salt17 && Rscript salt_parcels17.R
