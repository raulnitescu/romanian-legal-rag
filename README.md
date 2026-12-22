# Romanian Legal RAG: an event-driven ingestion pipeline on AWS

An assistant that answers questions about Romanian law (currently the **Constitution** and the **Criminal Code**) and cites the exact articles it used.

The interesting part is not the chat. It is the **pipeline that keeps the knowledge base up to date by itself**: once a day it checks the official legislation portal and re-processes **only the articles that actually changed**.

## Architecture

```mermaid
flowchart LR
  EB["EventBridge<br/>daily schedule"] --> F["Lambda 1<br/>fetcher"]
  F -- "only if the law text changed" --> RAW[("S3 raw/")]
  RAW -- "S3 event" --> C["Lambda 2<br/>chunker"]
  C -- "temp_chunks_*.jsonl" --> TMP[("S3 root")]
  TMP -- "S3 event" --> E["Lambda 3<br/>embedder"]
  SSM["SSM Parameter Store<br/>(SecureString, KMS)"] -. "Gemini API key" .-> E
  E -- "Gemini embeddings" --> KB[("S3 knowledge-base/")]
  KB --> N["Notebook<br/>search + answer"]
```

| Step | Lambda | Trigger | What it does |
|---|---|---|---|
| 1 | `legal-rag-fetcher` | EventBridge schedule, `cron(0 4 * * ? *)` | Downloads each law from legislatie.just.ro, removes menus/footers, then hashes the **cleaned** text. Writes to `raw/` only if the hash changed. |
| 2 | `legal-rag-chunker` | S3: prefix `raw/`, suffix `.txt` | Splits the law into **one chunk per article** (long articles are split by paragraph). Writes a temporary `temp_chunks_<law>.jsonl`. |
| 3 | `legal-rag-embedder` | S3: prefix `temp_chunks_`, suffix `.jsonl` | Compares each chunk's hash with the previous run and calls Gemini embeddings **only for new or modified articles**. Saves `knowledge-base/<law>.json`, deletes the temp file. |

## Design decisions

- **Chunk = article.** Legal text has a clear hierarchy (Part > Title > Chapter > Article > paragraph). Each chunk starts with its "address", e.g. `[Codul penal | Partea SPECIALĂ > Titlul I ... | Art. 199 - Violența în familie]`, so retrieval and citations stay precise.
- **No character overlap.** Overlap would glue the end of one article (often the penalty) to the start of the next. Context is kept in metadata instead: previous/next article and the list of articles it refers to (`art. 199` -> `188, 189, 193 ...`). At query time the notebook also pulls in those referenced articles.
- **Stable ID + fingerprint.** `chunk_id = law + article number` never changes; `hash` changes only when the text of the chunk changes. That is what makes daily incremental updates possible.
- **Clean before hashing.** The hash is computed on the cleaned law text, so a change in the website's menu or banner never triggers the pipeline.
- **One job per Lambda.** Fetching, chunking and embedding are separate, so I can change the chunking strategy and re-run only step 2 without downloading anything again.
- **No loops.** The two S3 triggers use different, non-overlapping prefixes (`raw/` and `temp_chunks_`), and each Lambda writes somewhere its own trigger does not listen, so no function can trigger itself.
- **Free-tier aware.** Gemini's free embedding tier is limited (about 100 requests/min, 30K tokens/min, 1K requests/day; each chunk counts as one request). The embedder sends small batches, waits and retries on `429`, saves partial progress, keeps the temp file if it could not finish, and re-triggers itself before the Lambda timeout.
- **Failure safety.** If one law fails, the others are still checked. If the website returns an error page, the good file in S3 is never overwritten. While a modified article waits for its new vector, its old version stays in the knowledge base.

## Security

- The **Gemini API key is not in the code or in the Lambda settings**. It lives in **SSM Parameter Store as a `SecureString`** (encrypted with the default AWS-managed KMS key, which has no extra cost) and the embedder reads it once per cold start.
- The embedder's execution role has a **least-privilege inline policy** that only allows reading that one parameter:

```json
{
  "Version": "2012-10-17",
  "Statement": [{
    "Effect": "Allow",
    "Action": "ssm:GetParameter",
    "Resource": "arn:aws:ssm:eu-central-1:*:parameter/legal-rag/gemini-api-key"
  }]
}
```

- `.env` (used only by the local notebook) is git-ignored. Nothing secret is committed.

## Data format

`knowledge-base/<law>.json` (about 2-7 MB per law):

```json
{
  "law": "codul_penal",
  "model": "gemini-embedding-001",
  "dim": 1536,
  "updated_at": "2026-12-11T12:38:57+00:00",
  "complete": true,
  "chunks": [
    {
      "chunk_id": "codul_penal__art_199__p1",
      "hash": "a3f9c2...",
      "text": "[Codul penal | ... | Art. 199 - Violența în familie]\n(1) ...",
      "metadata": {
        "act": "Codul penal",
        "article": "199",
        "article_title": "Violența în familie",
        "hierarchy": "Partea SPECIALĂ > Titlul I ... > Capitolul III ...",
        "references": ["188", "189", "193", "194", "195", "196"],
        "prev_article": "Art. 198 - ...",
        "next_article": "Art. 200 - ..."
      },
      "embedding": [0.0123, -0.0345, "... 1536 numbers"]
    }
  ]
}
```

Current size: 609 chunks (156 from the Constitution + 453 from the Criminal Code).

## Query side

`notebooks/legal_assistant.ipynb` loads the knowledge base from S3, embeds the question (`RETRIEVAL_QUERY`), finds the closest articles by cosine similarity, adds the articles they refer to, and asks Gemini to answer **only** from those articles, with citations.

```
pip install jupyter ipykernel google-genai boto3 numpy python-dotenv
cp .env.example .env     # then fill in the values
```

## AWS setup (done in the console)

Each file in `lambdas/` is the code of the Lambda function with the same name. In the console, paste it into the function's `lambda_function.py` (the handler stays `lambda_function.lambda_handler`).

1. **S3 bucket** with three areas: `raw/`, the root (`temp_chunks_*`), and `knowledge-base/`.
2. **Lambda 1 (fetcher):** Python, timeout 1 min, EventBridge schedule `cron(0 4 * * ? *)`.
3. **Lambda 2 (chunker):** Python, timeout 30 s, S3 trigger: prefix `raw/`, suffix `.txt`.
4. **Lambda 3 (embedder):** Python, timeout 15 min, 512 MB, S3 trigger: prefix `temp_chunks_`, suffix `.jsonl`.
5. **Parameter Store:** create `/legal-rag/gemini-api-key` as a `SecureString` with the Gemini key.
6. **IAM:** each Lambda's role can read/write the bucket; the embedder role also has the inline policy above.

## Known limitations / roadmap

- [ ] **Evaluation set** (about 30 questions with the correct article) to measure "correct article in the top 6".
- [ ] **Hybrid search** (embeddings + BM25) for exact references like "art. 188".
- [ ] More laws (Civil Code, Labor Code, ...), tracking of repealed articles and the consolidation date.
- [ ] CloudWatch alarm when a daily run fails.
- [ ] Infrastructure as code (Terraform).
- [ ] A small API / web page on top of the knowledge base.

## Disclaimer

This is a technical project, not legal advice. Answers are generated from the retrieved articles and can be wrong.
