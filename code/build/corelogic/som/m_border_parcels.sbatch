#!/bin/bash
#SBATCH -J bparcel
#SBATCH -p cpunormal,gpunormal
#SBATCH --cpus-per-task=16
#SBATCH --mem=128G
#SBATCH --time=12:00:00
#SBATCH -o /home/jr2728/ptax_explore/logs/bparcel_%j.out
# Parcel-level border pull for designs/border_parcel (text/notes/border_parcel_rd_design.md §5):
#   head : m_border_parcels.sql        parcel universe within the 35-mi prefilter grid (grid_cells_35mi.csv from 00_points.R)
#   years: m_border_parcels_year.sql   per roll year Y0..Y1: the parcels' roll rows and the nominal-rate fit samples
#   fit  : m_border_cellfit.R          median-regression nominal rate per cell x year x homestead group (+ pooled), quality q02
#   tail : m_border_parcels_tail.sql   deeds, border_parcels.parquet, border_events.parquet
# sbatch --export=ALL,STEP=all,Y0=2011,Y1=2024 m_border_parcels.sbatch   (STEP=head|years|pull|fit|tail|fittail|all)
#   1% test: sbatch -p default_queue -c 8 --mem=48G -t 03:00:00 --export=ALL,SAMPLE='AND hash(clip) % 100 = 0',DIR=~/ptax_explore/border_parcel_test,Y0=2015,Y1=2017 m_border_parcels.sbatch
# Files needed in ~/ptax_explore: the four files above and border_parcel/grid_cells_35mi.csv (scp from the laptop).
STEP=${STEP:-all}; Y0=${Y0:-2011}; Y1=${Y1:-2024}; DIR=${DIR:-/home/jr2728/ptax_explore/border_parcel}; SAMPLE=${SAMPLE:-}
mkdir -p "$DIR" /home/jr2728/ptax_explore/tmp; cd /home/jr2728/ptax_explore
MEM="SET threads=$SLURM_CPUS_PER_TASK; SET memory_limit='$((SLURM_MEM_PER_NODE * 8 / 10 / 1024))GB';"
run_sql() { date; ~/.local/bin/duckdb -c ".read $1" || exit 1; date; }
if [ "$STEP" = "all" ] || [ "$STEP" = "head" ] || [ "$STEP" = "pull" ]; then
  { echo "$MEM"; sed -e "s#__SAMPLE__#$SAMPLE#g" -e "s#__DIR__#$DIR#g" -e "s/__Y0__/$Y0/g" -e "s/__Y1__/$Y1/g" m_border_parcels.sql; } > "$DIR/m_head.sql"
  run_sql "$DIR/m_head.sql"
fi
if [ "$STEP" = "all" ] || [ "$STEP" = "years" ] || [ "$STEP" = "pull" ]; then
  { echo "$MEM"; echo "SET temp_directory='/home/jr2728/ptax_explore/tmp'; SET preserve_insertion_order=false;"
    echo "ATTACH '/gpfs/project/corelogic_database/corelogic_public.db' AS cl (READ_ONLY);"; echo ".timer on"
    echo "CREATE TEMP TABLE p AS SELECT clip FROM '$DIR/parcel_list.parquet';"
    for y in $(seq $Y0 $Y1); do sed -e "s#__DIR__#$DIR#g" -e "s/__Y__/$y/g" m_border_parcels_year.sql; done; } > "$DIR/m_years_${Y0}_${Y1}.sql"
  run_sql "$DIR/m_years_${Y0}_${Y1}.sql"; ls -la "$DIR"; du -sh "$DIR"
fi
if [ "$STEP" = "all" ] || [ "$STEP" = "fit" ] || [ "$STEP" = "fittail" ]; then
  module load r/4.3.2-3hmj; export OMP_NUM_THREADS=1 OPENBLAS_NUM_THREADS=1
  date; Rscript m_border_cellfit.R "$DIR" $Y0 $Y1 || exit 1; date
fi
if [ "$STEP" = "all" ] || [ "$STEP" = "tail" ] || [ "$STEP" = "fittail" ]; then
  { echo "$MEM"; sed -e "s#__DIR__#$DIR#g" m_border_parcels_tail.sql; } > "$DIR/m_tail.sql"
  run_sql "$DIR/m_tail.sql"; ls -la "$DIR"; du -sh "$DIR"
fi
