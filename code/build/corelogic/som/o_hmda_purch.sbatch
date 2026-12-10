#!/bin/bash
#SBATCH -J build_hmda
#SBATCH -p default_queue
#SBATCH --time=02:00:00
#SBATCH --cpus-per-task=16
#SBATCH --mem=120G
#SBATCH -o /home/jr2728/ptax_explore/logs/build_hmda_%j.out
set -eu
date; hostname
~/.local/bin/duckdb -c ".read /home/jr2728/ptax_repo/code/build/corelogic/som/o_hmda_purch.sql"
date
