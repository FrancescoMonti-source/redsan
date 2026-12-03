"""Build the GHM severity tables read by cora_ghs_fallback() for one year.

Usage:
    python tools/build_ghm_cma_tables.py <manual-volume-1.pdf> <year>

The input is volume 1 of the GHM manual of that campaign, as published in the
Bulletin officiel (annexe IV of the arrêté). The five CSV files are written to
inst/extdata/ghm-cma/<year>/:

  cma-niveaux.csv            annex 4: level (2 to 4) of each complication (CMA),
                             with its annex 5 exclusion list numbers
  exclusions-par-dp.csv      annex 5 part 1: DP/DR items that cancel a CMA
  exclusions-par-racine.csv  annex 5 part 2: GHM roots that cancel a CMA
  racines.csv                annex 3: age effect and D-lists of each root
  listes-d.csv               annex 3: codes of each D-list (never a CMA in the
                             roots that name it)

Codes are written without the dot. Needs `pdftotext` (poppler) and the Python
package `pdfplumber`.

Each page is assigned to an annex by its footer ("Annexe 4-12"), so the script
does not depend on page numbers. A new year can still change the layout: after
a build, check that the counts printed below are close to last year's, then run
cora_ghs_fallback() on a known period and look at the share of CALCUL_OK.
"""

import csv
import os
import re
import subprocess
import sys
from collections import defaultdict

import pdfplumber


def pages_by_annex(pdf_path):
    text = subprocess.run(
        ["pdftotext", "-layout", pdf_path, "-"],
        check=True, capture_output=True, text=True,
    ).stdout
    annex = {}
    for index, page in enumerate(text.split("\f")):
        found = re.findall(r"Annexe (\d+)-\d+\s*$", page, flags=re.M)
        if found:
            annex[index] = found[-1]
    pages = defaultdict(list)
    for index, page in enumerate(text.split("\f")):
        if index in annex:
            pages[annex[index]].append((index, page))
    return pages


def no_dot(code):
    return code.replace(".", "")


def parse_annex_4(pages):
    row = re.compile(
        r"^\s*([A-Z]\d{2}(?:\.[0-9+]+)?)\s+([234])\s+(\d+|-)\s+(\d+|-)\s+(.*)$"
    )
    rows = {}
    for _, page in pages:
        for line in page.splitlines():
            m = row.match(line)
            if m:
                code, level, dp_list, root_list, _ = m.groups()
                rows[code] = (
                    no_dot(code), level,
                    "" if dp_list == "-" else dp_list,
                    "" if root_list == "-" else root_list,
                )
    return list(rows.values())


def parse_annex_3(pages):
    lines = [line for _, page in pages for line in page.splitlines()]
    first_list = next(
        i for i, line in enumerate(lines) if re.match(r"^\s*Liste D-\d{3}", line)
    )
    roots = {}
    for line in lines[:first_list]:
        m = re.match(r"^(\d{2}[CMKZ]\d{2})( X)?\s", line)
        if not m:
            continue
        age = re.search(r"\b(69|79)\((1|1-2|1-3)\)", line)
        roots[m.group(1)] = (
            m.group(1),
            "1" if m.group(2) else "0",
            age.group(1) if age else "",
            age.group(2) if age else "",
            ";".join(re.findall(r"D-\d{3}", line)),
        )
    d_lists = defaultdict(set)
    current = None
    code = re.compile(r"(?:^|\s{2,})([A-Z]\d{2}(?:\.[0-9A-Z+]+)?)(?=\s{2,}|\s+[A-Z(])")
    for line in lines[first_list:]:
        m = re.match(r"^\s*Liste (D-\d{3})", line)
        if m:
            current = m.group(1)
            continue
        if current:
            for c in code.findall(line):
                d_lists[current].add(no_dot(c))
    return list(roots.values()), d_lists


def parse_annex_5(pdf_path, page_indexes):
    parts = {1: {}, 2: {}}
    part = None
    last = None
    with pdfplumber.open(pdf_path) as pdf:
        for i in page_indexes:
            page = pdf.pages[i]
            text = page.extract_text() or ""
            if "Partie 1 : Listes" in text:
                part = 1
            if "Partie 2 : Listes" in text:
                part = 2
                last = None
            if part is None:
                continue
            lists = parts[part]
            for table in page.extract_tables():
                for row in table:
                    if not row:
                        continue
                    key = (row[0] or "").strip()
                    value = " ".join(x for x in row[1:] if x)
                    value = re.sub(r"-\s*\n\s*", "-", value).replace("\n", " ")
                    if key.isdigit():
                        lists[key] = (lists.get(key, "") + " " + value).strip()
                        last = key
                    elif key == "" and last:
                        lists[last] = (lists[last] + " " + value).strip()
    # A range can break across two table rows ("I38-" then "I41").
    for lists in parts.values():
        for key, value in lists.items():
            lists[key] = re.sub(r"-\s+", "-", value)
    return parts[1], parts[2]


def write(path, header, rows):
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f, lineterminator="\n")
        w.writerow(header)
        w.writerows(rows)
    print(f"{os.path.basename(path)}: {len(rows)} rows")


def main(pdf_path, year):
    out = os.path.join(os.path.dirname(__file__), "..", "inst", "extdata",
                       "ghm-cma", year)
    os.makedirs(out, exist_ok=True)
    pages = pages_by_annex(pdf_path)

    cma = parse_annex_4(pages["4"])
    write(os.path.join(out, "cma-niveaux.csv"),
          ["CODE", "NIVEAU", "LISTE_DP", "LISTE_RACINE"], cma)

    by_dp, by_root = parse_annex_5(pdf_path, [i for i, _ in pages["5"]])
    write(os.path.join(out, "exclusions-par-dp.csv"), ["LISTE", "DP"],
          [(k, no_dot(item)) for k, v in by_dp.items() for item in v.split()])
    write(os.path.join(out, "exclusions-par-racine.csv"), ["LISTE", "RACINE"],
          [(k, item) for k, v in by_root.items() for item in v.split()])

    roots, d_lists = parse_annex_3(pages["3"])
    write(os.path.join(out, "racines.csv"),
          ["RACINE", "AGE_MOINS_2", "AGE_BORNE", "AGE_NIVEAUX", "LISTES_D"],
          roots)
    write(os.path.join(out, "listes-d.csv"), ["LISTE_D", "CODE"],
          [(k, c) for k, v in d_lists.items() for c in sorted(v)])

    named = {d for r in roots for d in r[4].split(";") if d}
    missing = sorted(named - set(d_lists))
    if missing:
        print("D-lists named by a root but not printed:", ", ".join(missing))


if __name__ == "__main__":
    if len(sys.argv) != 3 or not re.fullmatch(r"\d{4}", sys.argv[2]):
        sys.exit(__doc__)
    main(sys.argv[1], sys.argv[2])
