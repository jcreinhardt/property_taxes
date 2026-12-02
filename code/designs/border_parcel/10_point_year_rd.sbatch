#!/bin/bash
#SBATCH -J pyrd
#SBATCH -o /home/jr2728/ptax_explore/pointyear/pyrd_%j.out
# cd ~/ptax_explore/pointyear && sbatch --account=pi_johng $(~/ptax_explore/jobsize.sh 12:00:00) --time=12:00:00 10_point_year_rd.sbatch
# (resumable: rerunning continues after the last finished batch; NPTS=10 for a test into FOUT=test.csv)
module purge; module load R/4.4.2-gfbf-2024a R-bundle-CRAN/2024.11-foss-2024a
export R_LIBS_USER=/home/jr2728/R/4.4
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1 FLEXIBLAS_NUM_THREADS=1 MKL_NUM_THREADS=1   # one BLAS thread per forked worker: multithreaded BLAS stalls mclapply
cd ~/ptax_explore/pointyear && Rscript 10_point_year_rd.R
