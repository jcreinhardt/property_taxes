#!/bin/bash -l
#SBATCH --account=pi_johng
#SBATCH --partition=day
#SBATCH --job-name=bparcel
#SBATCH --chdir=/home/jr2728/ptax_explore
#SBATCH --output=/home/jr2728/ptax_explore/logs/%x_%j.out
# Bouchet port of build/corelogic/som/m_border_parcels.sbatch (same SQL and R, paths substituted): the parcel-level border pull of
# designs/border_parcel from corelogic.db (ATTACHed READ_ONLY), outputs in scratch (nothing under /nfs/roberts/pi/).
# Needs in ~/ptax_repo/code/build/corelogic/som/: m_border_parcels.sql, m_border_parcels_year.sql, m_border_cellfit.R, m_border_parcels_tail.sql;
# $DIR/grid_cells_35mi.csv (copy of data/built/geo/border_points/grid_cells_35mi.csv).
# cd ~/ptax_explore && sbatch $(~/ptax_explore/jobsize.sh 06:00:00) --time=06:00:00 --export=ALL,STEP=all ~/ptax_repo/code/build/corelogic/bouchet/m_border_parcels.sbatch
#   STEP = head|years|fit|tail|all or a space-separated list (STEP="fit tail");  test: SAMPLE='AND hash(clip) % 100 = 0' DIR=/nfs/roberts/scratch/pi_csl53/jr2728/border_parcel_test
set -u; STEP=${STEP:-all}; has() { [ "$STEP" = all ] || [[ " $STEP " == *" $1 "* ]]; }; Y0=${Y0:-2011}; Y1=${Y1:-2024}; SAMPLE=${SAMPLE:-}; DIR=${DIR:-/nfs/roberts/scratch/pi_csl53/jr2728/border_parcel}
SQ=/home/jr2728/ptax_repo/code/build/corelogic/som; TMP=/nfs/roberts/scratch/pi_csl53/jr2728/duckdb_tmp; mkdir -p "$DIR" "$TMP"
DB=/nfs/roberts/pi/pi_csl53/corelogic/database/corelogic.db; DUCK=/home/jr2728/bin/duckdb-1.5.6
MEM="SET threads=$SLURM_CPUS_PER_TASK; SET memory_limit='$((SLURM_MEM_PER_NODE * 8 / 10 / 1024))GB';"
port() { sed -e "s#/gpfs/project/corelogic_database/corelogic_public.db#$DB#g" -e "s#/home/jr2728/ptax_explore/tmp#$TMP#g" \
             -e "s#/home/jr2728/ptax_explore/border_parcel/grid_cells_35mi.csv#$DIR/grid_cells_35mi.csv#g" -e "s#__DIR__#$DIR#g" "$@"; }
run_sql() { echo "== $1 $(date -Is)"; $DUCK -c ".read $1" || { echo "FAILED $1"; exit 1; }; echo "== done $(date -Is)"; }
echo "host=$(hostname) cpus=$SLURM_CPUS_PER_TASK mem=${SLURM_MEM_PER_NODE}M step=$STEP dir=$DIR"
if has head; then
  { echo "$MEM"; port -e "s#__SAMPLE__#$SAMPLE#g" -e "s/__Y0__/$Y0/g" -e "s/__Y1__/$Y1/g" $SQ/m_border_parcels.sql; } > "$DIR/m_head.sql"; run_sql "$DIR/m_head.sql"; fi
if has years; then
  { echo "$MEM"; echo "SET temp_directory='$TMP'; SET preserve_insertion_order=false;"; echo "ATTACH '$DB' AS cl (READ_ONLY);"; echo ".timer on"
    echo "CREATE TEMP TABLE p AS SELECT clip FROM '$DIR/parcel_list.parquet';"
    for y in $(seq $Y0 $Y1); do port -e "s/__Y__/$y/g" $SQ/m_border_parcels_year.sql; done; } > "$DIR/m_years.sql"; run_sql "$DIR/m_years.sql"; fi
if has fit; then
  module load R/4.4.2-gfbf-2024a R-bundle-CRAN/2024.11-foss-2024a; export R_LIBS_USER=/home/jr2728/R/4.4 OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
  echo "== cellfit $(date -Is)"; Rscript $SQ/m_border_cellfit.R "$DIR" $Y0 $Y1 || { echo "FAILED cellfit"; exit 1; }; fi
if has tail; then
  { echo "$MEM"; port $SQ/m_border_parcels_tail.sql; } > "$DIR/m_tail.sql"; run_sql "$DIR/m_tail.sql"; fi
ls -la "$DIR" | head -40; du -sh "$DIR"
