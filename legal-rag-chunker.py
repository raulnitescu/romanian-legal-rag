"""
Lambda 2 - legal-rag-chunker

Triggered by S3 when raw/<law>.txt is written.
Splits the cleaned law into ONE CHUNK PER ARTICLE (very long articles are split by paragraph)
and writes the root-level temporary file  temp_chunks_<law>.jsonl  (one chunk per line).
The embedder Lambda picks that file up, creates the vectors, saves them to knowledge-base/
and deletes the temporary file.
"""
import hashlib
import json
import re
import urllib.parse

import boto3

BUCKET_NAME = "asistent-juridic-ro-raul"
RAW_PREFIX = "raw/"
TEMP_PREFIX = "temp_chunks_"  # temporary file in the bucket root
MAX_CHARS = 2500              # longer articles are split by paragraph

# Human-readable law names, by file name (kept in Romanian: they become part of the chunk text)
ACT_NAMES = {
    "constitutia_romaniei": "Constituția României",
    "codul_penal": "Codul penal",
}

s3 = boto3.client("s3")

# Structure markers of Romanian laws: Partea (Part), Titlul (Title), Capitolul (Chapter),
# Secțiunea (Section), Articolul (Article), "(1)" = numbered paragraph
RE_PART = re.compile(r"^Partea\s+\S+")
RE_TITLE = re.compile(r"^Titlul\s+[IVXLCDM]+\b")
RE_CHAPTER = re.compile(r"^Capitolul\s+[IVXLCDM]+\b")
RE_SECTION = re.compile(r"^Sec[tţț]iunea\s")
RE_ARTICLE = re.compile(r"^Articolul\s+(\d+(?:\^\d+)?)\s*(.*)$")
RE_PARAGRAPH = re.compile(r"(?=\(\d+\)\s)")


# ---------------------------------------------------------------
# 1. Read the law line by line and collect the articles
# ---------------------------------------------------------------
def read_articles(text):
    level = {"part": "", "title": "", "chapter": "", "section": ""}
    articles = []
    article = None

    for line in text.split("\n"):
        line = line.strip()
        if not line:
            continue

        if RE_PART.match(line):
            level = {"part": line, "title": "", "chapter": "", "section": ""}
        elif RE_TITLE.match(line):
            level.update(title=line, chapter="", section="")
        elif RE_CHAPTER.match(line):
            level.update(chapter=line, section="")
        elif RE_SECTION.match(line):
            level["section"] = line
        elif m := RE_ARTICLE.match(line):
            if article:
                articles.append(article)
            number, rest = m.group(1), m.group(2)
            # Article title = text before "(1)", if there is one
            if "(1)" in rest:
                title, body = rest.split("(1)", 1)
                body = "(1)" + body
            else:
                title, body = "", rest  # title cannot be separated reliably
            article = {
                "number": number,
                "title": title.strip(),
                "path": " > ".join(v for v in level.values() if v),
                "lines": [body.strip()] if body.strip() else [],
                "notes": [],
            }
        elif line.startswith("[NOTA]"):  # note marker written by the fetcher Lambda
            if article:
                article["notes"].append(line.replace("[NOTA]", "").strip())
        elif article:
            article["lines"].append(line)

    if article:
        articles.append(article)
    return articles


# ---------------------------------------------------------------
# 2. Cross-references: "art. 188", "art. 193-195" -> [188, 193, 194, 195]
# ---------------------------------------------------------------
def find_references(text, own_number):
    found = []
    for a, b in re.findall(r"\bart\.\s*(\d+)(?:\s*-\s*(\d+))?", text):
        if b and int(b) > int(a) and int(b) - int(a) <= 20:
            found += [str(n) for n in range(int(a), int(b) + 1)]
        else:
            found.append(a)
    references = []
    for n in found:
        if n != own_number and n not in references:
            references.append(n)
    return references


# ---------------------------------------------------------------
# 3. Split articles that are too long, by paragraph
# ---------------------------------------------------------------
def split_article(body, header):
    if len(header) + len(body) <= MAX_CHARS:
        return [body]

    paragraphs = [p.strip() for p in RE_PARAGRAPH.split(body) if p.strip()]
    if len(paragraphs) <= 1:
        return [body]  # no numbered paragraphs: keep it whole

    # Paragraph (1) states the basic rule -> repeat it as context at the start of the following parts
    anchor = paragraphs[0] if len(paragraphs[0]) < 400 else paragraphs[0][:350] + "..."
    parts, current = [], ""
    for p in paragraphs:
        if current and len(header) + len(current) + len(p) > MAX_CHARS:
            parts.append(current)
            current = f"(Context: {anchor})\n{p}"
        else:
            current = f"{current}\n{p}" if current else p
    if current:
        parts.append(current)
    return parts


# ---------------------------------------------------------------
# 4. Build the final chunks
# ---------------------------------------------------------------
def build_chunks(text, file_name):
    law_code = file_name.rsplit(".", 1)[0]
    law_name = ACT_NAMES.get(law_code, law_code.replace("_", " ").capitalize())
    articles = read_articles(text)
    chunks = []

    def label(a):
        return f"Art. {a['number']}" + (f" - {a['title']}" if a["title"] else "")

    for i, article in enumerate(articles):
        body = "\n".join(article["lines"])
        header = f"[{law_name} | {article['path']} | {label(article)}]"
        parts = split_article(body, header)

        for p, part in enumerate(parts, start=1):
            chunk_text = f"{header}\n{part}"
            chunks.append({
                # Stable ID: does not change when the text changes -> we know what to replace
                "chunk_id": f"{law_code}__art_{article['number']}__p{p}",
                # Fingerprint: changes only when the text of this chunk changes
                "hash": hashlib.sha256(chunk_text.encode("utf-8")).hexdigest(),
                "text": chunk_text,  # this is what gets embedded
                "metadata": {
                    "act": law_name,
                    "source_file": file_name,
                    "article": article["number"],
                    "article_title": article["title"],
                    "hierarchy": article["path"],
                    "part": f"{p}/{len(parts)}",
                    "prev_article": label(articles[i - 1]) if i > 0 else None,
                    "next_article": label(articles[i + 1]) if i < len(articles) - 1 else None,
                    "references": find_references(part, article["number"]),
                    "notes": article["notes"],
                },
            })
    return chunks


# ---------------------------------------------------------------
# 5. Lambda entry point: starts when a new file appears in raw/
#    (or manually: {"key": "raw/codul_penal.txt"}; with an empty event -> every file in raw/)
# ---------------------------------------------------------------
def process(key):
    file_name = key.split("/")[-1]
    text = s3.get_object(Bucket=BUCKET_NAME, Key=key)["Body"].read().decode("utf-8")
    chunks = build_chunks(text, file_name)

    out_key = TEMP_PREFIX + file_name.rsplit(".", 1)[0] + ".jsonl"
    body = "\n".join(json.dumps(c, ensure_ascii=False) for c in chunks)
    s3.put_object(
        Bucket=BUCKET_NAME,
        Key=out_key,
        Body=body.encode("utf-8"),
        ContentType="application/x-ndjson; charset=utf-8",
    )
    print(f"[OK] {key} -> {out_key} ({len(chunks)} chunks)")
    return {"chunks": len(chunks), "output": out_key}


def lambda_handler(event, context):
    event = event or {}
    if "Records" in event:  # started by S3
        keys = [urllib.parse.unquote_plus(r["s3"]["object"]["key"]) for r in event["Records"]]
    elif "key" in event:  # started manually for one law
        keys = [event["key"]]
    else:  # started manually with an empty event -> every law in raw/
        listing = s3.list_objects_v2(Bucket=BUCKET_NAME, Prefix=RAW_PREFIX).get("Contents", [])
        keys = [o["Key"] for o in listing if o["Key"].endswith(".txt")]

    results = {}
    for key in keys:
        if not (key.startswith(RAW_PREFIX) and key.endswith(".txt")):
            print(f"[SKIP] {key} is not a .txt file in raw/")
            continue
        try:
            results[key] = process(key)
        except Exception as e:
            results[key] = f"ERROR: {e}"
            print(f"[ERROR] {key} -> {e}")

    return {"statusCode": 200, "body": results}
