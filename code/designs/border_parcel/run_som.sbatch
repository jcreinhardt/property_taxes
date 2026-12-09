#!/bin/bash
#SBATCH -J bpfull
#SBATCH -p gpunormal
#SBATCH --cpus-per-task=16
#SBATCH --mem=120G
#SBATCH --time=04:00:00
#SBATCH --requeue
#SBATCH -o /home/jr2728/ptax_explore/logs/bpfull_%j.out
# The full-data run of designs/border_parcel on SOM (the 4 GB pull stays there): steps 01 -> 00 -> 02 -> 03 -> 04 -> 05 -> 06 with
# source corelogic, from the repository mirror ~/ptax_repo (code/ rsynced from the laptop; data/built/corelogic/border_units/pull ->
# ~/ptax_explore/border_parcel; data/built/geo/border_points/ copied). Short limit + --requeue keeps it cancellable for GPU users.
# sbatch --export=ALL,START=01[,SRC=corelogic] code/designs/border_parcel/run_som.sbatch   (START = first step to run: 01 00 02 03 04 05 06 07)
set -u; START=${START:-01}; SRC=${SRC:-corelogic}
module purge; module load r/4.3.2-3hmj
export PTAX_ROOT=/home/jr2728/ptax_repo PTAX_DB_THREADS=$SLURM_CPUS_PER_TASK PTAX_DB_MEM=90GB CORES=$SLURM_CPUS_PER_TASK
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
cd /home/jr2728/ptax_repo; mkdir -p data/tmp
run=0; for s in 01_corelogic_files 00_points 02_bin 03_rd 04_index_outcomes 05_event_studies 06_gap_contrast 07_pooled_diff_in_disc; do
  n=${s%%_*}; [ "$n" = "$START" ] && run=1; [ $run -eq 1 ] || continue
  echo "=== $s $(date)"; Rscript code/designs/border_parcel/$s.R $SRC || { echo "FAILED at $s $(date)"; exit 1; }
done; echo "=== done $(date)"; ls -la data/built/corelogic/border_units/ output/designs/border_parcel/ | head -60
