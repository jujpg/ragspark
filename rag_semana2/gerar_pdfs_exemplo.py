#!/usr/bin/env python3
"""Gera PDFs sintéticos para testar o pipeline de ingestão (Semana 2).

Os PDFs imitam a estrutura dos papers do corpus da Semana 1, mas o CONTEÚDO É
SINTÉTICO (stand-ins). Para o projeto final, basta colocar os PDFs reais em
data/pdfs/ e rodar o mesmo pipeline.

Recursos presentes nos PDFs, para exercitar a extração:
  - cabeçalho e rodapé repetidos em todas as páginas (rodapé com nº de página);
  - palavras hifenizadas na quebra de linha ("distri-" / "buted");
  - tabelas com grade (para o detector de tabelas);
  - páginas só com imagem (simulam scan, precisam de OCR);
  - página em branco;
  - um PDF sem metadados de título (testa o fallback de título).

Uso:
  python gerar_pdfs_exemplo.py --out data
  python gerar_pdfs_exemplo.py --out data --stress 3   # 3 cópias de cada PDF (carga maior)
"""
from __future__ import annotations

import argparse
import io
import random
from pathlib import Path

from PIL import Image as PILImage
from PIL import ImageDraw, ImageFont
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import cm
from reportlab.platypus import (Image, PageBreak, Paragraph, SimpleDocTemplate,
                                Spacer, Table, TableStyle)

# (arquivo, título, autores, venue, ano, nº de páginas, sistema, unidades, métrica, baseline,
#  páginas com tabela, páginas só-imagem, páginas em branco, com_metadados)
DOCS = [
    ("01_spark_working_sets", "Cluster Computing with Working Sets", "M. Zaharia, M. Chowdhury, M. Franklin",
     "HotCloud", 2010, 7, "Spark", "datasets", "iteration time", "Hadoop", {3, 5}, set(), set(), True),
    ("02_resilient_distributed_datasets", "Resilient Distributed Datasets", "M. Zaharia, M. Chowdhury, T. Das",
     "NSDI", 2012, 14, "The RDD abstraction", "partitions", "recovery time", "replication", {4, 8, 11}, set(), set(), True),
    ("03_spark_sql", "Relational Data Processing in Spark", "M. Armbrust, R. Xin, C. Lian",
     "SIGMOD", 2015, 12, "Spark SQL", "DataFrames", "query latency", "Shark", {3, 6, 7, 10}, set(), set(), True),
    ("04_structured_streaming", "Structured Streaming", "M. Armbrust, T. Das, J. Torres",
     "SIGMOD", 2018, 12, "Structured Streaming", "micro-batches", "end-to-end latency", "Flink", {5, 9}, set(), {6}, True),
    ("05_mapreduce", "MapReduce: Simplified Data Processing", "J. Dean, S. Ghemawat",
     "OSDI", 2004, 13, "MapReduce", "splits", "job completion time", "sequential scan", {7, 10}, set(), set(), False),
    ("06_google_file_system", "The Google File System", "S. Ghemawat, H. Gobioff, S. Leung",
     "SOSP", 2003, 15, "GFS", "chunks", "read throughput", "NFS", {5, 9, 12}, set(), set(), True),
    ("07_bigtable", "Bigtable: A Distributed Storage System", "F. Chang, J. Dean, S. Ghemawat",
     "OSDI", 2006, 14, "Bigtable", "tablets", "random read latency", "a relational store", {6, 10}, {5, 6}, set(), True),
    ("08_rag", "Retrieval-Augmented Generation", "P. Lewis, E. Perez, A. Piktus",
     "NeurIPS", 2020, 19, "RAG", "passages", "exact match", "a closed-book model", {8, 12, 15, 17}, set(), set(), True),
    ("09_dense_passage_retrieval", "Dense Passage Retrieval", "V. Karpukhin, B. Oguz, S. Min",
     "EMNLP", 2020, 13, "DPR", "passages", "top-20 accuracy", "BM25", {4, 7, 9}, set(), set(), True),
    ("10_attention_is_all_you_need", "Attention Is All You Need", "A. Vaswani, N. Shazeer, N. Parmar",
     "NIPS", 2017, 11, "The Transformer", "tokens", "BLEU score", "recurrent models", {5, 8}, set(), set(), True),
]

SENTENCES = [
    "{S} divides the input into {U} and assigns each one to a worker, which keeps {M} low even when the cluster grows.",
    "In our evaluation, {S} improves {M} by a factor of {X} compared with {B}, using the same number of machines.",
    "A key design decision is to keep {U} in memory whenever possible, so repeated access avoids costly disk reads.",
    "The scheduler places tasks close to the data, which reduces network traffic and improves overall {M}.",
    "When a node fails, {S} recomputes only the lost {U}, so recovery is fast and the job does not restart.",
    "Users describe the computation with a small set of operators, and the runtime handles {H1}<br/>{H2} transparently.",
    "We measured {M} on clusters of different sizes and observed that {S} scales almost linearly up to {N} nodes.",
    "Compared with {B}, the approach of {S} trades a small amount of {M} for much simpler programming.",
    "The {U} are stored with enough metadata to support {H1}<br/>{H2} and to rebuild any {U} on demand.",
    "Section {K} describes how {S} handles skewed {U}, a common cause of stragglers in large production jobs.",
]
HYPHENATED = [("distri-", "buted"), ("para-", "llelization"), ("optimi-", "zation"),
              ("replica-", "tion"), ("synchroni-", "zation"), ("coordi-", "nation")]


def sentence(rng: random.Random, d: dict) -> str:
    t = rng.choice(SENTENCES)
    h1, h2 = rng.choice(HYPHENATED)
    return t.format(S=d["S"], U=d["U"], M=d["M"], B=d["B"], X=f"{rng.uniform(1.2, 20):.1f}x",
                    N=rng.choice([50, 100, 200, 400]), K=rng.randint(2, 6), H1=h1, H2=h2)


def paragraph(rng, d, n):
    return " ".join(sentence(rng, d) for _ in range(n))


def scan_image(lines: list[str]) -> io.BytesIO:
    """Imagem de página 'escaneada': só pixels, sem camada de texto."""
    img = PILImage.new("RGB", (1200, 1600), "white")
    draw = ImageDraw.Draw(img)
    font = ImageFont.load_default(size=34)
    y = 120
    for ln in lines:
        draw.text((90, y), ln, fill="black", font=font)
        y += 60
    buf = io.BytesIO()
    img.save(buf, format="PNG")
    buf.seek(0)
    return buf


def build_pdf(spec, out_dir: Path, seed: int) -> Path:
    (fname, title, authors, venue, year, n_pages, S, U, M, B, table_pages, image_pages,
     blank_pages, with_meta) = spec
    rng = random.Random(seed)
    d = dict(S=S, U=U, M=M, B=B)
    styles = getSampleStyleSheet()
    body = ParagraphStyle("body", parent=styles["BodyText"], fontSize=10.5, leading=14)
    h1 = ParagraphStyle("h1", parent=styles["Heading1"], fontSize=18)
    h2 = ParagraphStyle("h2", parent=styles["Heading2"], fontSize=13)
    cap = ParagraphStyle("cap", parent=styles["Italic"], fontSize=9)
    skip_chrome = image_pages | blank_pages
    header = f"{title[:45]} - {venue} {year}"

    def chrome(canvas, doc):
        if doc.page in skip_chrome:
            return
        canvas.saveState()
        canvas.setFont("Helvetica", 9)
        canvas.drawString(2 * cm, A4[1] - 1.2 * cm, header)
        canvas.drawCentredString(A4[0] / 2, 1.2 * cm, f"Page {doc.page}")
        canvas.restoreState()

    story = []
    tcount = 0
    for p in range(1, n_pages + 1):
        if p in blank_pages:
            story.append(Spacer(1, 1))
        elif p in image_pages:
            story.append(Image(scan_image([f"{title} (scanned page {p})", ""] +
                                          [paragraph(rng, d, 1)[:75] for _ in range(14)]),
                               width=15 * cm, height=20 * cm))
        elif p == 1:
            story += [Paragraph(title, h1), Paragraph(authors, body), Spacer(1, 10),
                      Paragraph("Abstract", h2),
                      Paragraph("[SYNTHETIC TEST DOCUMENT - stand-in for the real paper] " + paragraph(rng, d, 4), body),
                      Spacer(1, 6), Paragraph(paragraph(rng, d, 4), body)]
        else:
            story.append(Paragraph(f"{p - 1}. Section {p - 1}", h2))
            n_par = 2 if p in table_pages else 3
            for _ in range(n_par):
                story += [Paragraph(paragraph(rng, d, 3), body), Spacer(1, 6)]
            if p in table_pages:
                tcount += 1
                rows = [["System", "Workload", "Time (s)", "Speedup"]]
                for _ in range(5):
                    rows.append([rng.choice([S, B, "Baseline-X"]), rng.choice(["wordcount", "join", "sort", "pagerank"]),
                                 f"{rng.uniform(5, 900):.1f}", f"{rng.uniform(1, 25):.1f}x"])
                tb = Table(rows, hAlign="LEFT")
                tb.setStyle(TableStyle([("GRID", (0, 0), (-1, -1), 0.6, colors.black),
                                        ("BACKGROUND", (0, 0), (-1, 0), colors.lightgrey),
                                        ("FONTSIZE", (0, 0), (-1, -1), 9)]))
                story += [tb, Spacer(1, 4), Paragraph(f"Table {tcount}: Results for {M} (synthetic).", cap)]
        if p < n_pages:
            story.append(PageBreak())

    out = out_dir / f"{fname}.pdf"
    kwargs = dict(pagesize=A4, leftMargin=2.2 * cm, rightMargin=2.2 * cm, topMargin=2.2 * cm, bottomMargin=2.2 * cm)
    if with_meta:
        kwargs.update(title=title, author=authors)
    SimpleDocTemplate(str(out), **kwargs).build(story, onFirstPage=chrome, onLaterPages=chrome)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--out", default="data")
    ap.add_argument("--stress", type=int, default=0, help="gera N cópias de cada PDF em data/pdfs_stress")
    a = ap.parse_args()
    root = Path(a.out)
    pdfs = root / "pdfs"
    pdfs.mkdir(parents=True, exist_ok=True)
    for i, spec in enumerate(DOCS):
        build_pdf(spec, pdfs, seed=100 + i)

    # Casos defeituosos: PDF truncado, arquivo que não é PDF, arquivo vazio.
    edge = root / "pdfs_edge"
    edge.mkdir(exist_ok=True)
    good = (pdfs / "01_spark_working_sets.pdf").read_bytes()
    (edge / "corrompido_truncado.pdf").write_bytes(good[: len(good) // 3])
    (edge / "nao_e_pdf.pdf").write_bytes(b"isto e apenas texto, nao um PDF\n" * 20)
    (edge / "vazio.pdf").write_bytes(b"")
    (edge / "ok_01.pdf").write_bytes(good)  # um arquivo bom no meio dos ruins

    if a.stress:
        st = root / "pdfs_stress"
        st.mkdir(exist_ok=True)
        for k in range(a.stress):
            for p in sorted(pdfs.glob("*.pdf")):
                # comentário após %%EOF: PDF continua válido, mas o hash do conteúdo muda
                (st / f"{p.stem}_c{k}.pdf").write_bytes(p.read_bytes() + f"\n%copy-{k}\n".encode())
    print(f"PDFs em {pdfs}: {len(list(pdfs.glob('*.pdf')))} | casos de borda em {edge}")


if __name__ == "__main__":
    main()
