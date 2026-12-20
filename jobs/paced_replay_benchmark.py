#!/usr/bin/env python3
"""Replay an exact set of landed CSV bytes at a controlled event rate."""
import argparse
import csv
import hashlib
import io
import shutil
import time
from pathlib import Path

ap=argparse.ArgumentParser()
ap.add_argument("--source",type=Path,required=True)
ap.add_argument("--out",type=Path,required=True)
ap.add_argument("--rate",type=float,default=27.0)
a=ap.parse_args()
a.out.mkdir(parents=True,exist_ok=True)
files=sorted(a.source.glob("*.csv"),key=lambda p:p.name)
start=time.monotonic(); rows_total=0; digests=[]
for i,src in enumerate(files,1):
    content=src.read_bytes()
    text=content.decode("utf-8-sig",errors="replace")
    records=list(csv.reader(io.StringIO(text,newline="")))
    n=max(0,len(records)-(1 if records and records[0] and records[0][0].strip().lower()=="event_id" else 0))
    out=a.out/f"replay_{i:04d}_{src.name}"
    tmp=out.with_suffix(out.suffix+".partial")
    tmp.write_bytes(content); tmp.replace(out)
    rows_total += n
    digests.append(hashlib.sha256(content).hexdigest())
    target_elapsed=rows_total/a.rate
    delay=target_elapsed-(time.monotonic()-start)
    if delay>0: time.sleep(delay)
    if i%20==0: print(f"files={i}/{len(files)} rows={rows_total} paced_rate={rows_total/(time.monotonic()-start):.2f}/s",flush=True)
elapsed=time.monotonic()-start
print(f"files={len(files)} rows={rows_total} elapsed_seconds={elapsed:.3f} achieved_rate={rows_total/elapsed:.3f}/s",flush=True)
print(f"content_manifest_sha256={hashlib.sha256(''.join(digests).encode()).hexdigest()}",flush=True)