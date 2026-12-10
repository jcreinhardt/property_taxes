#!/bin/bash
#SBATCH -J build_link
#SBATCH -p default_queue
#SBATCH --time=03:00:00
#SBATCH --cpus-per-task=16
#SBATCH --mem=140G
#SBATCH -o /home/jr2728/ptax_explore/logs/build_link_%j.out
set -eu
date; hostname
~/.local/bin/duckdb -c ".read /home/jr2728/ptax_repo/code/build/corelogic/som/o_cl_hmda_link.sql"
date
