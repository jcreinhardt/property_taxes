#!/bin/bash
#SBATCH -J saleroll
#SBATCH -p cpunormal,gpunormal
#SBATCH --cpus-per-task=16
#SBATCH --mem=64G
#SBATCH --time=08:00:00
#SBATCH -o /home/jr2728/ptax_explore/logs/saleroll_%j.out
# Sales joined to the rolls of tax years y-1 .. y+2 (m_sale_roll.sql + m_sale_roll_year.sql per roll year Y0..Y1), then one
# row per sale with the four offsets side by side (m_sale_roll_wide.sql -> sale_wide.parquet, the file copied to the laptop).
# sbatch --export=ALL,STEP=pull|wide|all,Y0=2011,Y1=2025 m_sale_roll.sbatch   (STEP=wide: 8 CPUs / 64G are enough)
#   test: sbatch -p default_queue -c 4 --mem=16G -t 00:30:00 --export=ALL,Y0=2018,Y1=2019,SAMPLE='WHERE hash(clip) % 500 = 0',DIR=~/ptax_explore/sale_roll_test m_sale_roll.sbatch
STEP=${STEP:-all}; Y0=${Y0:-2011}; Y1=${Y1:-2025}; DIR=${DIR:-/home/jr2728/ptax_explore/sale_roll}; SAMPLE=${SAMPLE:-}
mkdir -p "$DIR" /home/jr2728/ptax_explore/tmp; cd /home/jr2728/ptax_explore
MEM="SET threads=$SLURM_CPUS_PER_TASK; SET memory_limit='$((SLURM_MEM_PER_NODE * 8 / 10 / 1024))GB';"
if [ "$STEP" != "wide" ]; then
{ echo "$MEM"
  sed -e "s#__SAMPLE__#$SAMPLE#g" m_sale_roll.sql
  for y in $(seq $Y0 $Y1); do sed -e "s#__DIR__#$DIR#g" -e "s/__Y__/$y/g" m_sale_roll_year.sql; done; } > "$DIR/m_run_${Y0}_${Y1}.sql"
date; ~/.local/bin/duckdb -c ".read $DIR/m_run_${Y0}_${Y1}.sql" || exit 1; date; ls -la "$DIR"; du -sh "$DIR"
fi
if [ "$STEP" != "pull" ]; then
  { echo "$MEM"; sed -e "s#__DIR__#$DIR#g" m_sale_roll_wide.sql; } > "$DIR/m_wide.sql"
  date; ~/.local/bin/duckdb -c ".read $DIR/m_wide.sql" || exit 1; date; ls -la "$DIR/sale_wide.parquet"
fi
