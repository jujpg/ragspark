# Projeto RAG com Spark: Semana 2, Ingestão e preparação dos PDFs

Pipeline PySpark que lê PDFs, extrai texto página a página, identifica metadados e tabelas, estrutura tudo em Parquet e distribui o trabalho entre partições. Inclui uma simulação de processamento distribuído e a comparação de estratégias de particionamento.

> **Sobre os dados de teste.** O shell de desenvolvimento não acessa os sites dos papers, então os 10 PDFs em `data/pdfs/` são **sintéticos**: imitam o corpus da Semana 1 (mesmos nomes, mesmo nº de páginas, cabeçalho/rodapé repetidos, hifenização, tabelas com grade, páginas escaneadas e em branco), mas o **conteúdo é fictício**. Para o projeto final, coloque os PDFs reais em `data/pdfs/` e rode o mesmo comando; nada no código depende do conteúdo sintético. Os tempos abaixo valem para esta máquina (2 núcleos) e este corpus pequeno.

## 1. Estrutura

```
ingestao_pdfs_spark.py     pipeline (extração, metadados, tabelas, particionamento, Parquet, qualidade)
simular_distribuicao.py    compara estratégias de partição e simula clusters maiores
gerar_pdfs_exemplo.py      gera os PDFs sintéticos, os casos defeituosos e o corpus de carga
requirements.txt
data/pdfs/                 10 PDFs de teste        data/pdfs_edge/   arquivos defeituosos
saida/run_10pdfs/          resultado oficial: pages/  documents/  tables/  quality_report.json  run_info.json
saida/simulacao/           resultados da simulação (JSON e CSV)
```

## 2. Como executar

```bash
pip install -r requirements.txt            # requer Java 17+ (testado com Java 21)
python gerar_pdfs_exemplo.py --out data --stress 3     # opcional: gera os PDFs sintéticos
python ingestao_pdfs_spark.py --input data/pdfs --output saida/run_10pdfs \
       --master "local[2]" --strategy pages_balanced --partitions 4
python simular_distribuicao.py --input data/pdfs --master "local[2]" --label corpus10 --mode grid
```

Em cluster real, troque `--master` (por exemplo `yarn`) e `--input` por um caminho HDFS ou S3; o código não muda.

## 3. Pipeline

```
PDFs ─ binaryFile ─▶ [planejamento de partições] ─▶ mapInPandas (PyMuPDF) ─▶ pages/ (Parquet)
                                                                                 │ Spark SQL
                                                   documents/ ◀──────────────────┤
                                                   tables/    ◀──────────────────┤
                                                   quality_report.json ◀─────────┘
```

| Etapa | O que faz |
|---|---|
| Leitura | `spark.read.format("binaryFile")`: uma linha por PDF com `path`, `length`, `modificationTime`, `content`. |
| Extração | `mapInPandas` roda PyMuPDF dentro de cada partição, **um documento por vez** (lotes Arrow de 2 linhas, para não acumular PDFs na memória do worker). Saída: **uma linha por página**. |
| Limpeza | Normalização Unicode (NFKC), junção de palavras hifenizadas na quebra de linha (`distri-` + `buted`), reflow de linhas dentro do bloco, remoção de **cabeçalho e rodapé** (bloco inicial/final repetido na maioria das páginas, com dígitos normalizados para detectar "Page 3", "Page 4"...). O texto original fica em `text_raw` para auditoria. |
| Tabelas | `find_tables()` do PyMuPDF. Cada tabela vira Markdown e entra no `text_clean` na posição certa, e também em `tables/`. O texto dos blocos dentro da tabela não é duplicado na prosa. |
| Qualidade | Status por página (`ok`, `blank`, `needs_ocr`, `error`) e por documento (`ok`, `partial_ocr`, `repaired`, `error`). |
| Robustez | Arquivo vazio, não-PDF, protegido por senha ou sem páginas gera **uma linha de erro**, sem derrubar o job. PDF truncado que o MuPDF "repara" é marcado com `is_repaired`. Arquivos que o Spark ignora (0 bytes) são detectados pela reconciliação com a listagem do sistema de arquivos. |

## 4. Esquema dos dados

**`pages/`** (1 linha por página; `page_number = 0` indica falha do documento inteiro): `doc_id, file_name, path, file_size, modified_at, content_hash, doc_title, doc_author, pdf_created, pdf_producer, n_pages, page_number, text_raw, text_clean, n_chars, n_words, n_images, n_tables, tables_json, n_hf_removed, is_repaired, status, error, proc_ms, worker_pid, ingest_partition`

**`documents/`** (1 linha por documento): metadados, `pages_extracted/ok/blank/needs_ocr`, `total_chars/words/tables/images`, `hf_blocks_removed`, `proc_s`, `is_repaired`, `is_duplicate` (mesmo `content_hash`), `status`.

**`tables/`** (1 linha por tabela): `doc_id, file_name, page_number, table_id, n_rows, n_cols, bbox, markdown`.

`doc_id` = primeiros 16 caracteres do SHA-256 do conteúdo, estável entre execuções e usado para detectar duplicatas. A coluna `(doc_id, page_number)` será a chave para o chunking e para as citações de fonte (arquivo + página) definidas na Semana 1.

## 5. Particionamento

**Unidade atômica = o documento.** Um PDF não pode ser dividido entre workers sem reabrir o arquivo, então cada partição recebe PDFs inteiros. Isso fixa o teto de paralelismo: **o tempo mínimo é o do maior documento**.

Estratégias comparadas (10 PDFs, `local[2]`, medido):

| Estratégia | Partições (pedidas / com dados) | Extração (s) | Maior partição (s) | Skew máx/média |
|---|---|---|---|---|
| `default` (binaryFile sozinho, empacota por bytes) | auto / 2 | 12,1 | 10,2 | 1,11 |
| `repartition` | 4 / 4 | 10,7 | 7,4 | 1,69 |
| `repartition` | 10 / 10 | 11,3 | 3,1 | 1,56 |
| `by_hash` (hash do caminho) | 4 / 3 | 10,4 | 7,7 | 1,30 |
| `size_balanced` (LPT por bytes) | 4 / 4 | 12,0 | 5,8 | 1,27 |
| **`pages_balanced`** (LPT por nº de páginas) | 4 / 4 | 9,5 | 5,3 | 1,19 |
| **`pages_balanced`** | 10 / 10 | **9,3** | 2,6 | 1,50 |

Leitura dos resultados:

- O trabalho sequencial total é ~18,3 s. Com 2 núcleos o ideal seria ~9,1 s. `pages_balanced` chega a ~98% do ideal; o `default` fica em 12,1 s.
- **Bytes são um mau proxy de custo.** `07_bigtable.pdf` pesa 321 KB (imagens escaneadas), mas tem poucas páginas de texto. O custo está nas páginas com texto e tabelas, por isso balancear por páginas supera balancear por bytes.
- A passada que conta páginas custa ~0,25 s aqui (abre cada PDF sem extrair).
- Com 10 documentos e 2 núcleos, as diferenças entre estratégias são de décimos de segundo; o efeito de balanceamento fica mais claro na simulação abaixo e cresce com o corpus.
- O skew de 1,50 em `pages_balanced` com 10 partições é inevitável (1 documento por partição: 19 páginas contra média de 13).

**Decisão inicial:** `pages_balanced`, com nº de partições = 2 a 4 × nº de núcleos disponíveis (o código usa `min(nº de PDFs, 2 × defaultParallelism)` por padrão). Na saída, `pages/` é gravada com 1 arquivo Parquet por partição; antes dos embeddings (Semana 3) a tabela será reparticionada por nº de chunks, que é um custo diferente do da extração.

## 6. Simulação do processamento distribuído

**Medido** (cluster local): corpus de carga com 30 PDFs (~390 páginas), `pages_balanced`, 8 partições:

| Master | Extração (s) | Speedup vs `local[1]` | Processos Python |
|---|---|---|---|
| `local[1]` | 56,9 | 1,00x | 1 |
| `local[2]` | 31,5 | 1,80x | 2 |
| `local[4]` | 32,5 | 1,75x | 4 |

`local[4]` não ganha de `local[2]` porque a máquina tem **2 núcleos**: 4 workers só competem entre si. Isso mostra a distribuição entre processos, não escala real.

**Simulado** (modelo): usando o custo medido de cada documento, calcula o tempo em um cluster de W executores com escalonamento guloso (tarefa vai para o primeiro executor livre). **Não inclui** rede, serialização nem shuffle.

| Estratégia / partições | maior tarefa | 2 exec. | 4 exec. | 8 exec. | 16 exec. |
|---|---|---|---|---|---|
| `default` | 10,2 s | 10,2 s (1,8x) | 10,2 s (1,8x) | 10,2 s (1,8x) | 10,2 s (1,8x) |
| `repartition` / 4 | 8,0 s | 10,3 s (1,8x) | 8,0 s (2,3x) | 8,0 s (2,3x) | 8,0 s (2,3x) |
| `pages_balanced` / 4 | 5,1 s | 9,4 s (1,9x) | 5,1 s (3,6x) | 5,1 s (3,6x) | 5,1 s (3,6x) |
| `pages_balanced` / 10 | 2,5 s | 9,5 s (1,9x) | 5,0 s (3,7x) | 3,1 s (5,9x) | 2,5 s (7,3x) |

Conclusões:

- Poucas partições limitam o ganho: com 4 partições, mais executores não ajudam depois de 4.
- O teto é a maior tarefa (documento de 19 páginas ≈ 2,5 s): no limite, 18,3 s / 2,5 s ≈ 7,3x.
- Para PDFs muito grandes (centenas de páginas) será preciso **dividir o documento por intervalos de páginas** em tarefas separadas. Fica como melhoria futura.

## 7. Resultado vs. critérios de sucesso da Semana 1

| Critério | Meta | Resultado (10 PDFs) |
|---|---|---|
| PDFs lidos com texto extraído | ≥ 95% | **100%** (10/10) |
| Páginas vazias ou ilegíveis | ≤ 5% | **2,3%** (3 de 130: 1 em branco, 2 escaneadas) |
| Chunks com metadados completos | 100% | Metadados de documento e página completos em 100% das linhas (o chunking é a próxima etapa) |

Nota sobre a Semana 1: a meta dizia "≥ 9 de 10 (95%)", mas 9/10 equivale a 90%. Com 10 PDFs, a meta de 95% na prática exige 10 de 10, e foi essa a leitura usada aqui.

Também foram extraídas **26 tabelas** (soma exata das tabelas geradas) e removidos 254 blocos de cabeçalho/rodapé. No conjunto defeituoso (`data/pdfs_edge/`), o pipeline reportou corretamente 1 PDF truncado/reparado, 1 não-PDF e 1 arquivo vazio, e os critérios falharam como esperado.

## 8. Limitações conhecidas

- **Scans precisam de OCR.** Páginas `needs_ocr` ficam sem texto; falta integrar Tesseract (etapa futura).
- **Tabelas sem linhas de grade** (estilo "booktabs" dos papers reais) podem não ser detectadas pelo detector padrão; os testes aqui usam tabelas com grade. Vale medir nos PDFs reais.
- **Hifenização:** a junção `palavra-\nminúscula` também une compostos legítimos quebrados no hífen ("fault-\ntolerance" vira "faulttolerance").
- **Cabeçalho/rodapé** é heurístico (bloco inicial/final repetido em ≥ 50% das páginas, documentos com ≥ 4 páginas).
- **Layout em duas colunas e equações** não foram testados (os PDFs sintéticos têm uma coluna); os papers reais, sim, vão exigir conferência manual de amostras.
- **PDFs reais não foram testados**, e o notebook de exemplo do curso não pôde ser lido nesta sessão; vale reconciliar nomes de colunas e bibliotecas com ele.

## 9. Próximos passos (Semana 3)

1. Rodar o pipeline nos 10 PDFs reais e inspecionar amostras de `text_clean` (colunas, equações, tabelas).
2. Chunking (~500 tokens, overlap ~10 a 15%) sobre `pages/`, preservando `doc_id` e `page_number`.
3. Embeddings via `mapInPandas` e índice vetorial.
