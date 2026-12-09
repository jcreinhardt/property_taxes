#!/bin/bash -l
#SBATCH --account=pi_johng
#SBATCH --partition=day
#SBATCH --job-name=bpfull
#SBATCH --chdir=/home/jr2728/ptax_explore
#SBATCH --output=/home/jr2728/ptax_explore/logs/%x_%j.out
# The full-data run of designs/border_parcel on Bouchet: 01 -> 00 -> 02 -> 03 -> 03b -> 04 -> 05 -> 05b -> 06 -> 07 (source corelogic) from the
# repository mirror ~/ptax_repo (code/ rsynced from the laptop; ~/ptax_repo/data -> scratch; data/built/corelogic/border_units/pull ->
# the pull of build/corelogic/bouchet/m_border_parcels.sbatch; data/built/geo/border_points/ copied from the laptop).
# cd ~/ptax_explore && sbatch $(~/ptax_explore/jobsize.sh 08:00:00) --time=08:00:00 --export=ALL,START=01 ~/ptax_repo/code/designs/border_parcel/run_bouchet.sbatch
set -u; START=${START:-01}; STOP=${STOP:-07}; SRC=${SRC:-corelogic}
module load R/4.4.2-gfbf-2024a R-bundle-CRAN/2024.11-foss-2024a
export R_LIBS_USER=/home/jr2728/R/4.4 PTAX_ROOT=/home/jr2728/ptax_repo PTAX_DB_THREADS=$SLURM_CPUS_PER_TASK PTAX_DB_MEM=$((SLURM_MEM_PER_NODE * 75 / 100 / 1024))GB CORES=$SLURM_CPUS_PER_TASK
export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
cd /home/jr2728/ptax_repo; mkdir -p data/tmp
echo "host=$(hostname) cpus=$SLURM_CPUS_PER_TASK mem=${SLURM_MEM_PER_NODE}M db_mem=$PTAX_DB_MEM start=$START stop=$STOP"
run=0; for s in 01_corelogic_files 00_points 02_bin 03_rd 03b_point_deltas 04_index_outcomes 05_event_studies 05b_event_study_figure 06_gap_contrast 07_pooled_diff_in_disc; do
  n=${s%%_*}; [ "$n" = "$START" ] && run=1; [ $run -eq 1 ] || continue
  echo "=== $s $(date -Is)"; Rscript code/designs/border_parcel/$s.R $SRC || { echo "FAILED at $s $(date -Is)"; exit 1; }
  [ "$n" = "$STOP" ] && break
done; echo "=== done $(date -Is)"
