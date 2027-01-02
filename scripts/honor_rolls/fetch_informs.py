#!/usr/bin/env python3
"""INFORMS Fellows roll -> data/informs_fellows.csv (name, year, deceased, affiliation, source_url).

The alphabetical list (https://www.informs.org/Recognizing-Excellence/Fellows/Fellows-Alphabetical-List)
stopped at the class of 2024 when read on 2027-01-02 (445 fellows, 69 marked deceased with an asterisk);
later classes have their own pages with affiliations, 12 fellows each. The script reads the list, then every
class page after the list's last year until one is missing.

Run: python3 scripts/honor_rolls/fetch_informs.py
"""
import csv
import html
import os
import re
import urllib.error
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "data", "informs_fellows.csv")
BASE = "https://www.informs.org"
LIST_URL = BASE + "/Recognizing-Excellence/Fellows/Fellows-Alphabetical-List"
CLASS_URL = BASE + "/Recognizing-Excellence/Fellows/INFORMS-Fellows-Class-of-{year}"
USER_AGENT = "pip-score.org/1.0 (https://www.pip-score.org; honor rolls)"
FIELDS = ["name", "year", "deceased", "affiliation", "source_url"]


def fetch(url):
    req = urllib.request.Request(url, headers={"User-Agent": USER_AGENT})
    with urllib.request.urlopen(req, timeout=60) as r:
        return r.read().decode("utf-8", errors="replace")


def text_of(fragment):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", "", fragment))).strip()


def parse_list(page):
    """One <li> per fellow: a name (deceased fellows carry an asterisk), then "Elected in the Class of <year>".
    The markup varies (bold inside or outside the link, "Elected to", a bare year), so the name is
    everything before "Elected" or the closing year, and the year is the last four-digit number."""
    rows = []
    for item in re.findall(r"<li[^>]*>(.*?)</li>", page[page.find("-A-"):], flags=re.S | re.I):
        plain = text_of(item)
        years = re.findall(r"\b(?:19|20)\d{2}\b", plain)
        if not years or not re.search(r"Class|,\s*(?:19|20)\d{2}\s*$", plain):
            continue  # navigation and footer items
        name = re.split(r"[,.]?\s*Elected\b|,\s*(?=(?:19|20)\d{2}\s*$)", plain)[0]
        deceased = "*" in name
        name = name.replace("*", "").strip(" ,")
        link = re.search(r'href="([^"]*Award-Recipients[^"]*)"', item)
        url = link.group(1) if link else LIST_URL
        rows.append({"name": name, "year": years[-1], "deceased": int(deceased), "affiliation": "",
                     "source_url": BASE + url if url.startswith("/") else url})
    return rows


def parse_class(page, year, url):
    """Class pages: per fellow a name line, title and institution lines, then a citation starting with "For"."""
    body = re.sub(r"<(script|style)[^>]*>.*?</\1>", " ", page, flags=re.S | re.I)
    body = body[body.find("<h1"):]
    end = body.find("Related Content")
    body = body[:end] if end > 0 else body
    body = re.sub(r"<(br|/p|/li|/h\d|/div|/tr)[^>]*>", "\n", body, flags=re.I)
    lines = [text_of(line) for line in body.split("\n")]
    lines = [line for line in lines if line and line != "Share:"]
    rows, block = [], []
    for line in lines[2:]:  # the page title and the congratulation line come first
        if line.startswith("For "):
            if block:
                rows.append({"name": block[0], "year": str(year), "deceased": 0,
                             "affiliation": "; ".join(block[1:]), "source_url": url})
            block = []
        else:
            block.append(line)
    return rows


def main():
    rows = parse_list(fetch(LIST_URL))
    year = max(int(r["year"]) for r in rows) + 1
    while True:
        url = CLASS_URL.format(year=year)
        try:
            found = parse_class(fetch(url), year, url)
        except urllib.error.HTTPError:
            break
        if not found:
            break
        rows.extend(found)
        year += 1
    os.makedirs(os.path.dirname(OUT), exist_ok=True)
    with open(OUT, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()
        w.writerows(rows)
    print(f"{len(rows)} fellows ({sum(r['deceased'] for r in rows)} deceased), classes "
          f"{min(r['year'] for r in rows)}-{max(r['year'] for r in rows)} -> {OUT}")


if __name__ == "__main__":
    main()
