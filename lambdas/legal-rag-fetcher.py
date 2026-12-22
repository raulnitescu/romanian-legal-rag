"""
Lambda 1 - legal-rag-fetcher

Runs once a day (EventBridge schedule). For every law in URLS:
  download the page from legislatie.just.ro -> clean the text -> hash the CLEAN text
  -> write raw/<law>.txt to S3 only if the hash changed.

The hash is computed AFTER cleaning, so a change in the website's menu or banner
never triggers the rest of the pipeline. "UPDATED" means the law text itself changed.
"""
import hashlib
import html
import re
import urllib.request
from html.parser import HTMLParser

import boto3

BUCKET_NAME = "asistent-juridic-ro-raul"

# S3 file name -> official page (consolidated, up-to-date version of the law)
URLS = {
    "constitutia_romaniei.txt": "https://legislatie.just.ro/Public/DetaliiDocumentAfis/47355",
    "codul_penal.txt": "https://legislatie.just.ro/Public/DetaliiDocumentAfis/109854",
}

s3 = boto3.client("s3")


# ---------------------------------------------------------------
# 1. Download the page and extract its text
# ---------------------------------------------------------------
class TextExtractor(HTMLParser):
    """Collects the visible text of an HTML page (skips script/style/head/nav/footer)."""

    def __init__(self):
        super().__init__()
        self.chunks = []
        self.skip = False

    def handle_starttag(self, tag, attrs):
        if tag in ("script", "style", "head", "nav", "footer"):
            self.skip = True

    def handle_endtag(self, tag):
        if tag in ("script", "style", "head", "nav", "footer"):
            self.skip = False
        elif tag in ("p", "div", "br", "li", "h1", "h2", "h3", "h4", "tr"):
            self.chunks.append("\n")

    def handle_data(self, data):
        if not self.skip:
            text = data.strip()
            if text:
                self.chunks.append(text + " ")


def fetch_page_text(url):
    req = urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=25) as resp:
        raw_html = resp.read().decode("utf-8", errors="ignore")

    parser = TextExtractor()
    parser.feed(raw_html)
    text = html.unescape("".join(parser.chunks))
    lines = [re.sub(r"\s+", " ", line).strip() for line in text.split("\n")]
    return "\n".join(line for line in lines if line)


# ---------------------------------------------------------------
# 2. Clean the law text (done BEFORE hashing)
#    The string literals below are Romanian on purpose: they match the website's content.
# ---------------------------------------------------------------
STRUCT = r"(?:Partea|Titlul|Capitolul|Sec[tţț]iunea|Articolul)"  # Part / Title / Chapter / Section / Article


def clean_law_text(text):
    # 1. Cut everything before "Publicat în MONITORUL OFICIAL" (site menu, header)
    i = text.find("Publicat în MONITORUL OFICIAL")
    if i != -1:
        text = text[i:]

    # 2. Cut the site footer (Internet Explorer message etc.)
    j = text.find("× Inchide")
    if j != -1:
        text = text[:j]

    # 3. Find where the law really starts: the first "+ Articolul 1",
    #    then walk back over the "+ Partea / + Titlul / + Capitolul" lines right before it
    m = re.search(r"\+\s*Articolul\s+1\b", text)
    if m:
        start = m.start()
        while True:
            before = text[:start].rstrip()
            h = re.search(r"\+\s*(?:Partea|Titlul|Capitolul|Sec[tţț]iunea)\b[^+\n]*$", before)
            if not h:
                break
            start = h.start()
        text = text[start:]

    # 3b. Cut the closing formula and signatures ("Această lege a fost adoptată ...")
    k = text.find("Această lege a fost adoptată")
    if k != -1:
        text = text[:k]

    # 4. Site notes ("Notă ..." + next line) -> their own line, marked [NOTA].
    #    A note ends at the first year followed by a dot (e.g. "... din 16 iulie 2025.")
    text = re.sub(r"Notă\s*\.\.\.\s*\n(.*?\b(?:19|20)\d{2}\.)", r"\n[NOTA] \1\n", text)

    # 5. "..." between paragraphs -> new line
    text = re.sub(r"\s*\.\.\.\s*", "\n", text)

    # 6. Every Part/Title/Chapter/Section/Article on its own line, without the leading "+"
    text = re.sub(r"\s*\+\s*(" + STRUCT + r")\b", r"\n\1", text)

    # 7. Remove "-------" tails and extra spaces
    lines = []
    for line in text.split("\n"):
        line = re.sub(r"[ \t]+", " ", line).strip()
        line = re.sub(r"\s*-{3,}$", "", line)
        if line:
            lines.append(line)
    return "\n".join(lines)


# ---------------------------------------------------------------
# 3. Compare with what is already in S3
# ---------------------------------------------------------------
def get_existing_hash(key):
    try:
        obj = s3.get_object(Bucket=BUCKET_NAME, Key=key)
        return hashlib.sha256(obj["Body"].read()).hexdigest()
    except s3.exceptions.NoSuchKey:
        return None


def lambda_handler(event, context):
    results = {}
    print("=== START LAW CHECK ===")

    for filename, url in URLS.items():
        s3_key = f"raw/{filename}"
        try:
            new_text = clean_law_text(fetch_page_text(url))
        except Exception as e:
            # one failing law must not stop the others
            results[filename] = f"ERROR: {e}"
            print(f"[ERROR] {filename} -> {e}")
            continue

        # Safety net: if the site returned an error page, do not overwrite the good file in S3
        if "Articolul 1" not in new_text:
            results[filename] = "SKIPPED (page has no articles)"
            print(f"[SKIPPED] {filename} -> no articles found, not overwriting")
            continue

        new_hash = hashlib.sha256(new_text.encode("utf-8")).hexdigest()
        old_hash = get_existing_hash(s3_key)

        if new_hash != old_hash:
            s3.put_object(
                Bucket=BUCKET_NAME,
                Key=s3_key,
                Body=new_text.encode("utf-8"),
                ContentType="text/plain; charset=utf-8",
            )
            results[filename] = "UPDATED"
            print(f"[UPDATED] {filename} -> saved to S3 ({len(new_text)} characters)")
        else:
            results[filename] = "UNCHANGED"
            print(f"[UNCHANGED] {filename} -> no change detected")

    print(f"=== DONE: {results} ===")
    return {"statusCode": 200, "body": results}
