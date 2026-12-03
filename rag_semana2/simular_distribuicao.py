#!/usr/bin/env python3
"""Simulação de processamento distribuído e comparação de estratégias de particionamento.

Duas camadas de evidência:
  1. MEDIDO: roda o pipeline real no Spark (local[N]) com cada estratégia e mede tempo de parede,
     carga por partição, skew e quantos processos Python (worker_pid) participaram.
  2. SIMULADO: pega o custo medido de cada documento (execução sem concorrência) e calcula
     quanto tempo levaria num cluster com W executores (escalonamento guloso, como o do Spark).
     É um modelo: ignora rede, serialização e shuffle, serve para dimensionar e comparar.

Uso:
  python simular_distribuicao.py --input data/pdfs --master "local[2]" --label corpus10 --mode grid
  python simular_distribuicao.py --input data/pdfs_stress --master "local[4]" --label stress_l4 \
         --mode single --strategy size_balanced --partitions 8
"""
from __future__ import annotations

import argparse
import json
import warnings
from pathlib import Path

import pandas as pd

import ingestao_pdfs_spark as ing

warnings.filterwarnings("ignore")

GRID = [("default", None), ("repartition", 2), ("repartition", 4), ("repartition", 10), ("by_hash", 4),
        ("size_balanced", 4), ("pages_balanced", 2), ("pages_balanced", 4), ("pages_balanced", 10)]


def run_config(spark, input_path, root: Path, label, strategy, n):
    out = root / f"{label}_{strategy}_{n or 'auto'}"
    info = ing.run_pipeline(spark, input_path, str(out), strategy, n)
    pg = (spark.read.parquet(str(out / "pages"))
          .select("doc_id", "file_name", "file_size", "page_number", "proc_ms", "worker_pid", "ingest_partition")
          .toPandas())
    docs = (pg.groupby("doc_id").agg(file_name=("file_name", "first"), bytes=("file_size", "first"),
                                     part=("ingest_partition", "first"), pages=("page_number", lambda s: int((s > 0).sum())),
                                     cost_s=("proc_ms", lambda s: s.sum() / 1000)).reset_index())
    parts = (docs.groupby("part").agg(docs=("doc_id", "count"), pages=("pages", "sum"), bytes=("bytes", "sum"),
                                      cost_s=("cost_s", "sum")).reset_index())
    workers = pg.groupby("ingest_partition")["worker_pid"].nunique().to_dict()
    parts["workers"] = parts["part"].map(workers)
    mean_cost = parts.cost_s.mean()
    return {
        "label": label, "strategy": strategy, "n_requested": n if (n and strategy != "default") else "auto",
        "plan_s": info["plan_s"],
        "n_nonempty": int(len(parts)), "extract_s": info["extract_s"], "total_s": info["total_s"],
        "max_partition_s": round(float(parts.cost_s.max()), 2), "mean_partition_s": round(float(mean_cost), 2),
        "skew": round(float(parts.cost_s.max() / mean_cost), 2) if mean_cost else None,
        "distinct_python_workers": int(pg.worker_pid.nunique()),
        "partitions": parts.round(3).to_dict("records"),
        "doc_part": dict(zip(docs.doc_id, docs.part)), "doc_cost": dict(zip(docs.doc_id, docs.cost_s)),
        "doc_names": dict(zip(docs.doc_id, docs.file_name)),
    }


def simulate_cluster(part_costs: list[float], executors: int) -> float:
    """Escalonamento guloso: cada tarefa (partição) vai para o executor que ficar livre primeiro."""
    free = [0.0] * executors
    for c in part_costs:
        i = free.index(min(free))
        free[i] += c
    return max(free)


def scaling_table(result: dict, baseline_cost: dict, workers=(1, 2, 4, 8, 16, 32)):
    """Custo de cada partição = soma dos custos de documento medidos sem concorrência (baseline)."""
    costs = {}
    for doc, part in result["doc_part"].items():
        costs[part] = costs.get(part, 0.0) + baseline_cost.get(doc, result["doc_cost"][doc])
    task_costs = [costs[k] for k in sorted(costs)]
    total = sum(task_costs)
    rows = []
    for w in workers:
        mk = simulate_cluster(task_costs, w)
        rows.append({"executors": w, "makespan_s": round(mk, 2), "speedup": round(total / mk, 2),
                     "efficiency_pct": round(100 * total / mk / w, 1)})
    return {"total_work_s": round(total, 2), "largest_task_s": round(max(task_costs), 2), "rows": rows}


def md_table(df: pd.DataFrame) -> str:
    cols = list(df.columns)
    lines = ["| " + " | ".join(cols) + " |", "|" + "|".join("---" for _ in cols) + "|"]
    lines += ["| " + " | ".join(str(v) for v in r) + " |" for r in df.itertuples(index=False)]
    return "\n".join(lines)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--input", required=True)
    ap.add_argument("--master", default="local[2]")
    ap.add_argument("--label", default="sim")
    ap.add_argument("--mode", choices=["grid", "single"], default="grid")
    ap.add_argument("--strategy", default="size_balanced")
    ap.add_argument("--partitions", type=int, default=None)
    ap.add_argument("--root", default="saida/simulacao")
    a = ap.parse_args()

    root = Path(a.root)
    root.mkdir(parents=True, exist_ok=True)
    spark = ing.build_spark(a.master)
    spark.sparkContext.setLogLevel("ERROR")
    configs = GRID if a.mode == "grid" else [(a.strategy, a.partitions)]
    results = [run_config(spark, a.input, root, a.label, s, n) for s, n in configs]
    spark.stop()

    base = next((r for r in results if r["strategy"] == "default"), results[0])
    summary = pd.DataFrame([{
        "estratégia": r["strategy"], "partições pedidas": r["n_requested"], "não vazias": r["n_nonempty"],
        "planejamento (s)": r["plan_s"], "extração (s)": r["extract_s"], "maior partição (s)": r["max_partition_s"],
        "skew (máx/média)": r["skew"], "processos Python": r["distinct_python_workers"]} for r in results])
    print(f"\n### Medido ({a.master}, {a.label})\n" + md_table(summary))

    W = (2, 4, 8, 16)
    matrix, scalings = [], {}
    for r in results:
        sc = scaling_table(r, base["doc_cost"], workers=W)
        scalings[f"{r['strategy']}_{r['n_requested']}"] = sc
        row = {"estratégia": r["strategy"], "partições": r["n_requested"], "maior tarefa (s)": sc["largest_task_s"]}
        for x in sc["rows"]:
            row[f"{x['executors']} exec."] = f"{x['makespan_s']} s ({x['speedup']}x)"
        matrix.append(row)
    total = next(iter(scalings.values()))["total_work_s"]
    print(f"\n### Simulado: tempo total em cluster com W executores (trabalho total {total} s; entre parênteses, speedup)\n"
          + md_table(pd.DataFrame(matrix)))

    cand = [r for r in results if r["strategy"] == "pages_balanced"] or results
    best = max(cand, key=lambda r: r["n_nonempty"])
    print(f"\n### Carga por partição ({best['strategy']}, {best['n_requested']})\n"
          + md_table(pd.DataFrame(best["partitions"])[["part", "docs", "pages", "bytes", "cost_s", "workers"]]))
    sc = scalings[f"{best['strategy']}_{best['n_requested']}"]

    slim = [{k: v for k, v in r.items() if k not in ("doc_part", "doc_cost", "doc_names")} for r in results]
    (root / f"{a.label}.json").write_text(json.dumps(
        {"master": a.master, "measured": slim, "simulated": scalings},
        indent=2, ensure_ascii=False))
    summary.to_csv(root / f"{a.label}.csv", index=False)


if __name__ == "__main__":
    main()
