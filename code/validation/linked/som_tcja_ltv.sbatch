#!/bin/bash
#SBATCH -J tcja_ltv
#SBATCH -p default_queue
#SBATCH --time=01:30:00
#SBATCH --cpus-per-task=16
#SBATCH --mem=120G
#SBATCH -o /home/jr2728/ptax_explore/logs/tcja_ltv_%j.out
set -eu
date; hostname
cd /home/jr2728/ptax_explore/tcja
~/.local/bin/duckdb -bail -c ".read tcja_ltv.sql"
date
