#!/bin/bash
#SBATCH -J pydes
#SBATCH -o /home/jr2728/ptax_explore/pointyear/pydes_%j.out
# runs after 10_point_year_rd.sbatch (afterok); outputs in /nfs/roberts/scratch/pi_csl53/jr2728/pointyear/designs
module purge; module load R/4.4.2-gfbf-2024a R-bundle-CRAN/2024.11-foss-2024a
export R_LIBS_USER=/home/jr2728/R/4.4
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 FLEXIBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1   # one BLAS thread per forked worker: multithreaded BLAS stalls mclapply
cd ~/ptax_explore/pointyear && Rscript 11_pointyear_designs.R /nfs/roberts/scratch/pi_csl53/jr2728/pointyear/pointyear_rd.csv /home/jr2728/ptax_repo/data/built/geo/border_points/points_sign.parquet /nfs/roberts/scratch/pi_csl53/jr2728/pointyear/designs
