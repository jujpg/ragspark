#!/usr/bin/env python3
"""Pipeline de ingestão e preparação de PDFs com Spark (Semana 2 do projeto RAG).

Fluxo:
  PDFs --binaryFile--> DataFrame(path, length, content)
       --particionamento--> N partições (1 documento é a unidade atômica)
       --mapInPandas (PyMuPDF)--> 1 linha por PÁGINA, com texto, metadados e tabelas
       --Parquet--> pages/        (tabela principal, entrada da etapa de chunking)
       --Spark SQL--> documents/  (1 linha por documento: metadados e qualidade)
                      tables/     (1 linha por tabela detectada)
                      quality_report.json (métricas vs. critérios de sucesso da Semana 1)

Uso:
  python ingestao_pdfs_spark.py --input data/pdfs --output saida/run1 \
         --master "local[2]" --strategy pages_balanced --partitions 4
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
import time
import unicodedata
import warnings
from collections import Counter
from pathlib import Path

warnings.filterwarnings("ignore")

# Os workers Python do Spark precisam enxergar este módulo e usar o mesmo interpretador.
_HERE = str(Path(__file__).resolve().parent)
os.environ["PYTHONPATH"] = _HERE + os.pathsep + os.environ.get("PYTHONPATH", "")
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

MIN_CHARS_PAGE = 20          # páginas com menos texto que isso (e com imagem) -> precisam de OCR
INVALID_TITLES = {"", "untitled", "(anonymous)", "(unspecified)", "anonymous", "unspecified"}

OUTPUT_COLUMNS = [
    "doc_id", "file_name", "path", "file_size", "modified_at", "content_hash",
    "doc_title", "doc_author", "pdf_created", "pdf_producer", "n_pages", "page_number",
    "text_raw", "text_clean", "n_chars", "n_words", "n_images", "n_tables", "tables_json",
    "n_hf_removed", "is_repaired", "status", "error", "proc_ms", "worker_pid",
]
OUTPUT_DDL = """
    doc_id string, file_name string, path string, file_size long, modified_at timestamp,
    content_hash string, doc_title string, doc_author string, pdf_created string,
    pdf_producer string, n_pages int, page_number int, text_raw string, text_clean string,
    n_chars int, n_words int, n_images int, n_tables int, tables_json string,
    n_hf_removed int, is_repaired boolean, status string, error string, proc_ms double, worker_pid int
"""
TABLE_JSON_DDL = "array<struct<table_id:int,n_rows:int,n_cols:int,bbox:array<double>,markdown:string>>"


# --------------------------------------------------------------------------------------
# Extração (Python puro: testável sem Spark)
# --------------------------------------------------------------------------------------
def _pymupdf():
    try:
        import pymupdf
        return pymupdf
    except ImportError:  # versões antigas
        import fitz as pymupdf
        return pymupdf


def clean_block(text: str) -> str:
    """Normaliza um bloco de texto: unicode, hifenização de fim de linha e quebras de linha."""
    t = unicodedata.normalize("NFKC", text).replace("­", "")
    t = re.sub(r"(?<=\w)-\n(?=[a-z])", "", t)     # "distri-\nbuted" -> "distributed"
    t = re.sub(r"\s*\n\s*", " ", t)               # quebras de linha dentro do bloco = espaço
    t = re.sub(r"[ \t]+", " ", t)
    return t.strip()


def _norm_key(text: str) -> str:
    """Chave para detectar cabeçalho/rodapé repetido: números viram '#'."""
    return re.sub(r"\d+", "#", re.sub(r"\s+", " ", text.strip().lower()))


def _inside(bbox, x, y) -> bool:
    return bbox[0] <= x <= bbox[2] and bbox[1] <= y <= bbox[3]


def _extract_page(page) -> dict:
    t0 = time.perf_counter()
    text_raw = page.get_text("text", sort=True)
    n_images = len(page.get_images(full=True))

    tables = []
    try:
        for t in page.find_tables().tables:
            if t.row_count >= 2 and t.col_count >= 2:
                tables.append({"table_id": len(tables) + 1, "n_rows": int(t.row_count), "n_cols": int(t.col_count),
                               "bbox": [round(float(v), 1) for v in t.bbox], "markdown": t.to_markdown().strip()})
    except Exception:
        pass  # falha na detecção de tabelas não deve derrubar a página

    prose = []  # (y0, texto) dos blocos de texto fora das tabelas
    for b in page.get_text("blocks", sort=True):
        if b[6] != 0:
            continue
        cx, cy = (b[0] + b[2]) / 2, (b[1] + b[3]) / 2
        if any(_inside(tb["bbox"], cx, cy) for tb in tables):
            continue
        if b[4].strip():
            prose.append((b[1], b[4]))
    return {"text_raw": text_raw, "n_images": n_images, "tables": tables, "prose": prose,
            "ms": (time.perf_counter() - t0) * 1000}


def _header_footer_keys(pages: list[dict]) -> set[str]:
    """Primeiro/último bloco que se repete na maioria das páginas = cabeçalho/rodapé."""
    n = len(pages)
    if n < 4:
        return set()
    counts = Counter()
    for pg in pages:
        ends = {pg["prose"][0][1], pg["prose"][-1][1]} if pg["prose"] else set()
        for txt in ends:
            if len(txt) <= 150:
                counts[_norm_key(txt)] += 1
    return {k for k, c in counts.items() if c >= max(3, n // 2)}


def _error_row(base: dict, msg: str) -> list[dict]:
    row = dict(base, doc_title=None, doc_author=None, pdf_created=None, pdf_producer=None, n_pages=0,
               page_number=0, text_raw=None, text_clean=None, n_chars=0, n_words=0, n_images=0, n_tables=0,
               tables_json="[]", n_hf_removed=0, is_repaired=False, status="error", error=msg, proc_ms=0.0, worker_pid=os.getpid())
    return [row]


def process_pdf(path: str, content: bytes | None, modified_at=None) -> list[dict]:
    """Extrai um PDF inteiro e devolve 1 linha por página (ou 1 linha de erro se o arquivo falhar)."""
    content = bytes(content) if content is not None else b""
    sha = hashlib.sha256(content).hexdigest()
    base = {"doc_id": sha[:16], "file_name": os.path.basename(path), "path": path, "file_size": len(content),
            "modified_at": modified_at, "content_hash": sha}
    if not content:
        return _error_row(base, "arquivo vazio")

    pymupdf = _pymupdf()
    pymupdf.TOOLS.mupdf_display_errors(False)   # não poluir o stderr dos workers
    try:
        doc = pymupdf.open(stream=content, filetype="pdf")
    except Exception as e:
        return _error_row(base, f"não foi possível abrir: {type(e).__name__}")
    if doc.needs_pass:
        return _error_row(base, "PDF protegido por senha")
    if doc.page_count == 0:
        return _error_row(base, "PDF sem páginas (possivelmente corrompido)")

    pages = []
    for i in range(doc.page_count):
        try:
            pages.append(_extract_page(doc[i]))
        except Exception as e:
            pages.append({"text_raw": "", "n_images": 0, "tables": [], "prose": [], "ms": 0.0,
                          "error": f"falha na página: {type(e).__name__}"})

    hf = _header_footer_keys(pages)
    meta = doc.metadata or {}
    rows, first_line = [], None
    for i, pg in enumerate(pages, start=1):
        prose, removed = list(pg["prose"]), 0
        for idx in (0, -1):  # remove cabeçalho (primeiro bloco) e rodapé (último bloco)
            if prose and _norm_key(prose[idx][1]) in hf and len(prose[idx][1]) <= 150:
                prose.pop(idx)
                removed += 1
                if len(prose) == 0:
                    break
        items = [(y, clean_block(t)) for y, t in prose]
        items += [(tb["bbox"][1], f"[Table {tb['table_id']}]\n{tb['markdown']}") for tb in pg["tables"]]
        items = [it for it in sorted(items, key=lambda x: x[0]) if it[1]]
        text_clean = "\n\n".join(t for _, t in items)
        if first_line is None and prose:
            first_line = clean_block(prose[0][1])[:200]

        n_chars = len(text_clean)
        if pg.get("error"):
            status = "error"
        elif n_chars == 0 and pg["n_images"] == 0 and not pg["tables"]:
            status = "blank"
        elif n_chars < MIN_CHARS_PAGE and pg["n_images"] > 0:
            status = "needs_ocr"
        else:
            status = "ok"
        rows.append({**base, "page_number": i, "text_raw": pg["text_raw"], "text_clean": text_clean,
                     "n_chars": n_chars, "n_words": len(text_clean.split()), "n_images": pg["n_images"],
                     "n_tables": len(pg["tables"]), "tables_json": json.dumps(pg["tables"], ensure_ascii=False),
                     "n_hf_removed": removed, "is_repaired": bool(doc.is_repaired), "status": status, "error": pg.get("error"),
                     "proc_ms": round(pg["ms"], 2), "worker_pid": os.getpid()})

    title = (meta.get("title") or "").strip()
    if title.lower() in INVALID_TITLES:
        title = first_line or None            # fallback: primeira linha útil da 1ª página com texto
    for r in rows:
        r.update(doc_title=title, doc_author=(meta.get("author") or "").strip() or None,
                 pdf_created=meta.get("creationDate") or None, pdf_producer=(meta.get("producer") or "").strip() or None,
                 n_pages=doc.page_count)
    return rows


# --------------------------------------------------------------------------------------
# Spark
# --------------------------------------------------------------------------------------
def build_spark(master: str = "local[2]", app: str = "rag-ingestao-pdfs"):
    from pyspark.sql import SparkSession
    return (SparkSession.builder.master(master).appName(app)
            .config("spark.ui.enabled", "false")
            .config("spark.driver.memory", "2g")
            .config("spark.sql.shuffle.partitions", "8")
            # poucos PDFs por lote Arrow: o conteúdo binário não se acumula na memória do worker
            .config("spark.sql.execution.arrow.maxRecordsPerBatch", "2")
            .config("spark.sql.session.timeZone", "UTC")
            .getOrCreate())


def extract_partition(batches):
    import pandas as pd
    for pdf in batches:
        rows = []
        for r in pdf.itertuples(index=False):
            rows.extend(process_pdf(r.path, r.content, r.modificationTime))
        if rows:
            yield pd.DataFrame(rows, columns=OUTPUT_COLUMNS)


def lpt_bins(costs: dict[str, float], n: int) -> dict[str, int]:
    """Longest-Processing-Time: maiores custos primeiro, sempre na partição menos carregada."""
    loads, assign = [0.0] * n, {}
    for path, cost in sorted(costs.items(), key=lambda kv: -kv[1]):
        b = loads.index(min(loads))
        assign[path] = b
        loads[b] += cost
    return assign


def list_input_pdfs(spark, input_path: str) -> dict[str, int]:
    """Lista os PDFs direto no sistema de arquivos (Hadoop FS: local, HDFS, S3...).

    Serve para reconciliar com o que o Spark leu: o binaryFile ignora arquivos de 0 bytes
    sem avisar, e queremos que esse tipo de perda apareça no relatório de qualidade.
    """
    from urllib.parse import urlparse
    jvm = spark._jvm
    raw = str(input_path)
    uri = raw if "://" in raw or raw.startswith("file:") else "file://" + str(Path(raw).resolve())
    hpath = jvm.org.apache.hadoop.fs.Path(uri)
    fs = hpath.getFileSystem(spark._jsc.hadoopConfiguration())
    found, it = {}, fs.listFiles(hpath, True)
    while it.hasNext():
        st = it.next()
        name = st.getPath().getName()
        if name.lower().endswith(".pdf"):
            found[urlparse(st.getPath().toString()).path] = int(st.getLen())
    return found


def count_pages_partition(batches):
    """Passada leve: só abre cada PDF para contar páginas (milissegundos por arquivo)."""
    import pandas as pd
    pm = _pymupdf()
    pm.TOOLS.mupdf_display_errors(False)
    for pdf in batches:
        out = []
        for r in pdf.itertuples(index=False):
            try:
                n_pages = max(1, pm.open(stream=bytes(r.content), filetype="pdf").page_count)
            except Exception:
                n_pages = 1
            out.append((r.path, n_pages))
        yield pd.DataFrame(out, columns=["path", "n_pages"])


def _bin_keys(spark, n: int) -> dict[int, int]:
    """Para cada partição p (0..n-1), uma chave k tal que pmod(hash(k), n) == p.

    O repartition(n, coluna) do Spark usa pmod(murmur3(coluna), n). Calculando as chaves no
    próprio Spark, a atribuição documento -> partição fica EXATA (sem colisões de hash).
    """
    from pyspark.sql import functions as F
    rows = (spark.range(0, 64 * n).select("id", F.expr(f"pmod(hash(id), {n})").alias("p"))
            .groupBy("p").agg(F.min("id").alias("k")).collect())
    keys = {int(r.p): int(r.k) for r in rows}
    assert len(keys) == n, "não foi possível mapear todas as partições"
    return keys


def repartition_by_assignment(spark, df, assign: dict[str, int], n: int):
    from pyspark.sql import functions as F
    keys = _bin_keys(spark, n)
    mapping = spark.createDataFrame([(path, keys[b]) for path, b in assign.items()], "path string, bin_key long")
    return df.join(F.broadcast(mapping), "path").repartition(n, "bin_key").drop("bin_key")


def plan_partitions(spark, df, files: list[tuple[str, int]], strategy: str, n: int):
    """Define como os documentos se distribuem entre as partições (1 documento = 1 tarefa atômica).

    default         : o que o binaryFile faz sozinho: empacota arquivos por BYTES em ~1 partição por
                      núcleo. Ignora o custo real (páginas/tabelas) e é sensível a skew.
    repartition     : round-robin, N partições.
    by_hash         : hash do caminho (pode deixar partições vazias ou desiguais).
    size_balanced   : balanceia por tamanho do arquivo em bytes (proxy ruim: imagens pesam bytes, não CPU).
    pages_balanced  : balanceia pelo nº de páginas (proxy do custo real de extração). Recomendado.
    """
    n = max(1, min(n, len(files)))
    if strategy == "default":
        return df
    if strategy == "repartition":
        return df.repartition(n)
    if strategy == "by_hash":
        return df.repartition(n, "path")
    if strategy == "size_balanced":
        return repartition_by_assignment(spark, df, lpt_bins(dict(files), n), n)
    if strategy == "pages_balanced":
        pages = {r.path: int(r.n_pages) for r in
                 df.select("path", "content").mapInPandas(count_pages_partition, "path string, n_pages int").collect()}
        return repartition_by_assignment(spark, df, lpt_bins(pages, n), n)
    raise ValueError(f"estratégia desconhecida: {strategy}")


def run_pipeline(spark, input_path: str, output_path: str, strategy: str = "pages_balanced",
                 n_partitions: int | None = None) -> dict:
    from pyspark.sql import functions as F
    out = Path(output_path)
    out.mkdir(parents=True, exist_ok=True)
    t_start = time.perf_counter()

    reader = (spark.read.format("binaryFile").option("pathGlobFilter", "*.pdf")
              .option("recursiveFileLookup", "true").load(str(input_path)))
    # listagem leve: o Spark poda a coluna `content`, então nenhum PDF é lido aqui
    files = [(r.path, int(r.length)) for r in reader.select("path", "length").collect()]
    if not files:
        raise SystemExit(f"nenhum PDF encontrado em {input_path}")
    from urllib.parse import urlparse
    on_disk = list_input_pdfs(spark, input_path)
    seen = {urlparse(p).path for p, _ in files}
    skipped = [{"file_name": os.path.basename(p), "file_size": sz,
                "error": "arquivo vazio (0 bytes), ignorado pelo Spark" if sz == 0 else "não lido pelo Spark"}
               for p, sz in sorted(on_disk.items()) if p not in seen]
    n = n_partitions or min(len(files), 2 * spark.sparkContext.defaultParallelism)

    t0 = time.perf_counter()
    planned = plan_partitions(spark, reader, files, strategy, n)
    plan_s = time.perf_counter() - t0
    pages = (planned.mapInPandas(extract_partition, OUTPUT_DDL)
             .withColumn("ingest_partition", F.spark_partition_id()))

    pages_path = str(out / "pages")
    t0 = time.perf_counter()
    pages.write.mode("overwrite").parquet(pages_path)          # dispara a extração distribuída
    extract_s = time.perf_counter() - t0

    pg = spark.read.parquet(pages_path)
    docs = build_documents(pg)
    docs.coalesce(1).write.mode("overwrite").parquet(str(out / "documents"))
    tabs = build_tables(pg)
    tabs.coalesce(1).write.mode("overwrite").parquet(str(out / "tables"))
    quality = quality_report(spark.read.parquet(str(out / "documents")), pg, skipped)
    (out / "quality_report.json").write_text(json.dumps(quality, indent=2, ensure_ascii=False))

    info = {"strategy": strategy, "n_partitions_requested": n, "n_files": len(files), "n_files_on_disk": len(on_disk),
            "total_bytes": sum(s for _, s in files), "plan_s": round(plan_s, 3), "extract_s": round(extract_s, 3),
            "total_s": round(time.perf_counter() - t_start, 3), "master": spark.sparkContext.master,
            "default_parallelism": spark.sparkContext.defaultParallelism, "output": str(out)}
    (out / "run_info.json").write_text(json.dumps(info, indent=2))
    return info


def build_documents(pg):
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    is_page = F.col("page_number") > 0
    docs = pg.groupBy("doc_id").agg(
        F.first("file_name").alias("file_name"), F.first("path").alias("path"),
        F.first("file_size").alias("file_size"), F.first("modified_at").alias("modified_at"),
        F.first("content_hash").alias("content_hash"), F.first("doc_title").alias("doc_title"),
        F.first("doc_author").alias("doc_author"), F.first("pdf_created").alias("pdf_created"),
        F.first("pdf_producer").alias("pdf_producer"), F.max("n_pages").alias("n_pages"),
        F.sum(F.when(is_page, 1).otherwise(0)).alias("pages_extracted"),
        F.sum((F.col("status") == "ok").cast("int")).alias("pages_ok"),
        F.sum((F.col("status") == "blank").cast("int")).alias("pages_blank"),
        F.sum((F.col("status") == "needs_ocr").cast("int")).alias("pages_needs_ocr"),
        F.sum("n_chars").alias("total_chars"), F.sum("n_words").alias("total_words"),
        F.sum("n_tables").alias("total_tables"), F.sum("n_images").alias("total_images"),
        F.max("is_repaired").alias("is_repaired"), F.sum("n_hf_removed").alias("hf_blocks_removed"), F.round(F.sum("proc_ms") / 1000, 3).alias("proc_s"),
        F.max(F.when((F.col("page_number") == 0) & (F.col("status") == "error"), 1).otherwise(0)).alias("doc_error"),
        F.first("error", ignorenulls=True).alias("error"),
    )
    docs = docs.withColumn("status", F.when(F.col("doc_error") == 1, "error")
                           .when(F.col("is_repaired"), "repaired")
                           .when(F.col("pages_needs_ocr") > 0, "partial_ocr").otherwise("ok")).drop("doc_error")
    w = Window.partitionBy("content_hash")
    return docs.withColumn("is_duplicate", F.count("*").over(w) > 1).orderBy("file_name")


def build_tables(pg):
    from pyspark.sql import functions as F
    exploded = (pg.where(F.col("n_tables") > 0)
                .withColumn("t", F.explode(F.from_json("tables_json", TABLE_JSON_DDL))))
    return exploded.select("doc_id", "file_name", "page_number", F.col("t.table_id").alias("table_id"),
                           F.col("t.n_rows").alias("n_rows"), F.col("t.n_cols").alias("n_cols"),
                           F.col("t.bbox").alias("bbox"), F.col("t.markdown").alias("markdown"))


def quality_report(docs, pg, skipped: list[dict] | None = None) -> dict:
    """Métricas de ingestão comparadas aos critérios de sucesso definidos na Semana 1."""
    d = docs.toPandas()
    skipped = skipped or []
    n_docs = len(d) + len(skipped)              # arquivos ignorados pelo Spark contam como falha
    docs_with_text = int((~d.status.isin(["error", "repaired"]) & (d.total_chars > 0)).sum())
    pages_total = int(d.pages_extracted.sum())
    pages_unusable = int((d.pages_blank + d.pages_needs_ocr).sum())
    pct_docs = docs_with_text / n_docs if n_docs else 0.0
    pct_unusable = pages_unusable / pages_total if pages_total else 1.0
    return {
        "documents": {"total": n_docs, "with_text": docs_with_text, "failed": int((d.status == "error").sum()) + len(skipped),
                      "with_ocr_pages": int((d.status == "partial_ocr").sum()),
                      "repaired": int((d.status == "repaired").sum()),
                      "with_tables": int((d.total_tables > 0).sum()), "duplicates": int(d.is_duplicate.sum()),
                      "failed_files": d[d.status == "error"][["file_name", "error"]].to_dict("records")
                      + [{"file_name": x["file_name"], "error": x["error"]} for x in skipped],
                      "repaired_files": d[d.status == "repaired"]["file_name"].tolist()},
        "pages": {"total": pages_total, "ok": int(d.pages_ok.sum()), "blank": int(d.pages_blank.sum()),
                  "needs_ocr": int(d.pages_needs_ocr.sum()), "tables_detected": int(d.total_tables.sum()),
                  "header_footer_blocks_removed": int(d.hf_blocks_removed.sum()),
                  "chars": int(d.total_chars.sum()), "words": int(d.total_words.sum())},
        "week1_criteria": {
            "pdfs_with_text_pct": {"value": round(pct_docs * 100, 1), "target": ">= 95", "met": pct_docs >= 0.95},
            "pages_blank_or_unreadable_pct": {"value": round(pct_unusable * 100, 1), "target": "<= 5",
                                              "met": pct_unusable <= 0.05},
        },
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--input", required=True)
    ap.add_argument("--output", required=True)
    ap.add_argument("--master", default="local[2]")
    ap.add_argument("--strategy", default="pages_balanced",
                    choices=["default", "repartition", "by_hash", "size_balanced", "pages_balanced"])
    ap.add_argument("--partitions", type=int, default=None)
    a = ap.parse_args()
    spark = build_spark(a.master)
    spark.sparkContext.setLogLevel("ERROR")
    info = run_pipeline(spark, a.input, a.output, a.strategy, a.partitions)
    print(json.dumps(info, indent=2))
    print(Path(a.output, "quality_report.json").read_text())
    spark.stop()


if __name__ == "__main__":
    main()
