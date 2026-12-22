"""
Lambda 3 - legal-rag-embedder

Triggered by S3 when the chunker Lambda writes temp_chunks_<law>.jsonl in the bucket root.
Creates one embedding vector per chunk with Gemini, saves knowledge-base/<law>.json,
then deletes the temporary file.

Embeddings are created ONLY for new or modified chunks (compares "hash" per "chunk_id"),
so a daily run costs almost nothing. The Gemini API key is read from AWS SSM Parameter Store
(SecureString, encrypted with KMS); it is never stored in the code or in the function settings.
"""
# ===================== SETTINGS (change only here) =====================
EMBEDDING_DIM = 1536                      # 768 / 1536 / 3072. If you change it, all embeddings are rebuilt automatically.
EMBEDDING_MODEL = "gemini-embedding-001"  # the same model (and dimension) must be used for the questions
BUCKET_NAME = "asistent-juridic-ro-raul"
TEMP_PREFIX = "temp_chunks_"              # temporary files left by the chunker in the bucket root
KB_PREFIX = "knowledge-base/"             # final result
BATCH_SIZE = 10                           # chunks sent to Gemini per request
MAX_EMBED_CHARS = 6000                    # safety: Gemini accepts about 2048 tokens per input
STOP_WHEN_SECONDS_LEFT = 300              # stop 5 min before the timeout; the next run continues where this one stopped
SSM_PARAMETER_NAME = "/legal-rag/gemini-api-key"  # SecureString parameter holding the Gemini key
# =======================================================================

import hashlib
import json
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

import boto3

GEMINI_URL = (
    "https://generativelanguage.googleapis.com/v1beta/models/"
    f"{EMBEDDING_MODEL}:batchEmbedContents"
)

s3 = boto3.client("s3")
ssm = boto3.client("ssm")

_gemini_key = None  # read once per cold start, then kept in memory


def gemini_key():
    """Reads the Gemini API key from Parameter Store (KMS-encrypted)."""
    global _gemini_key
    if _gemini_key is None:
        try:
            response = ssm.get_parameter(Name=SSM_PARAMETER_NAME, WithDecryption=True)
            _gemini_key = response["Parameter"]["Value"]
        except Exception as e:
            raise RuntimeError(
                f"Cannot read the API key from Parameter Store ({SSM_PARAMETER_NAME}). "
                f"Does the parameter exist, and does the role allow ssm:GetParameter? Details: {e}"
            )
    return _gemini_key


class QuotaExceeded(Exception):
    """Gemini keeps answering 429 (free-tier limit reached for now)."""


# ---------------------------------------------------------------
# 1. Call Gemini
# ---------------------------------------------------------------
def embed_batch(texts):
    body = {
        "requests": [
            {
                "model": f"models/{EMBEDDING_MODEL}",
                "content": {"parts": [{"text": t}]},
                "taskType": "RETRIEVAL_DOCUMENT",
                "outputDimensionality": EMBEDDING_DIM,
            }
            for t in texts
        ]
    }
    data = json.dumps(body).encode("utf-8")

    for attempt in range(4):
        req = urllib.request.Request(
            GEMINI_URL,
            data=data,
            headers={"Content-Type": "application/json", "x-goog-api-key": gemini_key()},
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=60) as r:
                response = json.loads(r.read())
            break
        except urllib.error.HTTPError as e:
            message = e.read().decode("utf-8", errors="ignore")[:500]
            if e.code == 429:  # too many requests: free-tier limits reset every minute
                if attempt < 3:
                    print("[429] Gemini says too many requests, waiting 60s")
                    time.sleep(60)
                    continue
                raise QuotaExceeded(message)
            if e.code in (500, 503) and attempt < 3:
                print(f"[RETRY] Gemini answered {e.code}, waiting 10s")
                time.sleep(10)
                continue
            raise RuntimeError(f"Gemini returned error {e.code}: {message}")

    vectors = []
    for emb in response["embeddings"]:
        v = emb["values"]
        if len(v) != EMBEDDING_DIM:
            raise RuntimeError(f"Gemini returned {len(v)} dimensions instead of {EMBEDDING_DIM}")
        norm = sum(x * x for x in v) ** 0.5 or 1.0
        vectors.append([round(x / norm, 6) for x in v])  # normalized: values between -1 and 1
    return vectors


# ---------------------------------------------------------------
# 2. Process one temp_chunks_<law>.jsonl file
# ---------------------------------------------------------------
def seconds_left(context):
    return context.get_remaining_time_in_millis() / 1000 if context else 10**6


def process(key, context):
    law = key[len(TEMP_PREFIX):].rsplit(".jsonl", 1)[0]
    kb_key = f"{KB_PREFIX}{law}.json"

    content = s3.get_object(Bucket=BUCKET_NAME, Key=key)["Body"].read().decode("utf-8")
    chunks = [json.loads(line) for line in content.splitlines() if line.strip()]
    if not chunks:
        s3.delete_object(Bucket=BUCKET_NAME, Key=key)
        print(f"[SKIPPED] {key} is empty, knowledge base left untouched")
        return "SKIPPED (empty file)"

    # What we already have in the knowledge base (only if same model and same dimension)
    old = {}
    try:
        kb = json.loads(s3.get_object(Bucket=BUCKET_NAME, Key=kb_key)["Body"].read())
        if kb.get("model") == EMBEDDING_MODEL and kb.get("dim") == EMBEDDING_DIM:
            old = {c["chunk_id"]: c for c in kb.get("chunks", [])}
        else:
            print(f"[INFO] {law}: model or dimension changed -> rebuilding everything")
    except s3.exceptions.NoSuchKey:
        print(f"[INFO] {law}: first run, embedding everything")

    # Compare chunk by chunk
    final, to_embed, seen = [], [], {}
    for c in chunks:
        if not c.get("hash"):
            c["hash"] = hashlib.sha256(c["text"].encode("utf-8")).hexdigest()
        cid = c.get("chunk_id") or c["hash"]
        seen[cid] = seen.get(cid, 0) + 1
        if seen[cid] > 1:  # safety: the same article appears twice in the text
            print(f"[WARN] {cid} appears more than once, renaming it")
            cid = f"{cid}__dup{seen[cid]}"
        rec = {**c, "chunk_id": cid}

        previous = old.get(cid)
        if previous and previous.get("hash") == rec["hash"] and previous.get("embedding"):
            rec["embedding"] = previous["embedding"]  # unchanged: keep the old vector
        else:
            to_embed.append(rec)  # new or modified
        final.append(rec)

    # Embed only what is new or modified
    stopped, done = None, 0
    for i in range(0, len(to_embed), BATCH_SIZE):
        if seconds_left(context) < STOP_WHEN_SECONDS_LEFT:
            stopped = "TIME"
            break
        group = to_embed[i:i + BATCH_SIZE]
        try:
            vectors = embed_batch([r["text"][:MAX_EMBED_CHARS] for r in group])
        except QuotaExceeded as e:
            print(f"[QUOTA] {law}: Gemini keeps refusing ({e}). Saving what is done.")
            stopped = "QUOTA"
            break
        for rec, vec in zip(group, vectors):
            rec["embedding"] = vec
        done += len(group)
        print(f"[EMBED] {law}: {done}/{len(to_embed)}")

    # What we save: everything that has a vector. A modified article that did not get its new vector
    # yet temporarily keeps its old version, so the knowledge base stays complete.
    saved = []
    for rec in final:
        if rec.get("embedding"):
            saved.append(rec)
        elif rec["chunk_id"] in old and old[rec["chunk_id"]].get("embedding"):
            saved.append(old[rec["chunk_id"]])
    removed = len(set(old) - {r["chunk_id"] for r in final})

    s3.put_object(
        Bucket=BUCKET_NAME,
        Key=kb_key,
        Body=json.dumps(
            {
                "law": law,
                "model": EMBEDDING_MODEL,
                "dim": EMBEDDING_DIM,
                "updated_at": datetime.now(timezone.utc).isoformat(),
                "complete": stopped is None,
                "chunks": saved,
            },
            ensure_ascii=False,
            separators=(",", ":"),
        ).encode("utf-8"),
        ContentType="application/json; charset=utf-8",
    )

    summary = {
        "total": len(final),
        "newly_embedded": done,
        "kept": len(final) - len(to_embed),
        "removed": removed,
        "remaining": len(to_embed) - done,
    }

    if stopped is None:
        s3.delete_object(Bucket=BUCKET_NAME, Key=key)  # finished, the temporary file is not needed anymore
        summary["status"] = "DONE"
    elif stopped == "TIME" and done > 0:
        # More work left: rewrite the temporary file so that a new run starts
        # and continues where this one stopped (finished chunks are not redone)
        s3.copy_object(
            Bucket=BUCKET_NAME,
            Key=key,
            CopySource={"Bucket": BUCKET_NAME, "Key": key},
            MetadataDirective="REPLACE",
            Metadata={"continuation": datetime.now(timezone.utc).isoformat()},
            ContentType="application/x-ndjson; charset=utf-8",
        )
        summary["status"] = "PARTIAL - a new run continues by itself"
    else:
        summary["status"] = "PARTIAL - temporary file kept, retry later"

    print(f"[{summary['status']}] {law} -> {kb_key} {summary}")
    return summary


# ---------------------------------------------------------------
# 3. Lambda entry point: starts when the chunker writes temp_chunks_*.jsonl in the root
#    (or manually: {"key": "temp_chunks_codul_penal.jsonl"}; with an empty event -> all of them)
# ---------------------------------------------------------------
def lambda_handler(event, context):
    gemini_key()  # read the key now, so that any error is clear and shows up right at the start

    event = event or {}
    if "Records" in event:
        keys = [urllib.parse.unquote_plus(r["s3"]["object"]["key"]) for r in event["Records"]]
    elif "key" in event:
        keys = [event["key"]]
    else:
        listing = s3.list_objects_v2(Bucket=BUCKET_NAME, Prefix=TEMP_PREFIX).get("Contents", [])
        keys = [o["Key"] for o in listing]

    results = {}
    print("=== START EMBEDDING ===")
    for key in keys:
        if not (key.startswith(TEMP_PREFIX) and key.endswith(".jsonl")):
            print(f"[SKIP] {key} is not a temp_chunks_*.jsonl file")
            continue
        try:
            results[key] = process(key, context)
        except Exception as e:  # the temporary file stays, so you can retry
            print(f"[ERROR] {key}: {e}")
            results[key] = f"ERROR: {e}"
    print(f"=== DONE: {results} ===")
    return {"statusCode": 200, "body": results}
