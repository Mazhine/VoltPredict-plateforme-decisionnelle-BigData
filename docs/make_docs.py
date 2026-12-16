#!/usr/bin/env python3
"""Convertit les livrables Markdown de VoltPredict en documents Word (.docx).

Un convertisseur minimal mais suffisant est implemente ici pour eviter toute
dependance a pandoc : titres, paragraphes, listes, tableaux, blocs de code,
citations et images.

Usage :
    python docs/make_docs.py
Sorties (dans docs/) :
    FICHE_PROPOSITION.docx, RAPPORT_TECHNIQUE.docx,
    FICHE_CONTRIBUTION.docx, GOUVERNANCE_RGPD.docx, DEMO.docx
"""
from __future__ import annotations

import os
import re

from docx import Document
from docx.enum.section import WD_SECTION
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Cm, Pt, RGBColor

DOCS_DIR = os.path.dirname(os.path.abspath(__file__))
PAGE_WIDTH_CM = 17.0
# La fiche proposition doit tenir sur une seule page : mise en page compacte.
_COMPACT = False
COMPACT_FILES = {"FICHE_PROPOSITION.md"}

DOCUMENTS = [
    ("FICHE_PROPOSITION.md", "VoltPredict — Fiche proposition"),
    ("RAPPORT_TECHNIQUE.md", "VoltPredict — Rapport technique"),
    ("FICHE_CONTRIBUTION.md", "VoltPredict — Fiche de contribution individuelle"),
    ("GOUVERNANCE_RGPD.md", "VoltPredict — Gouvernance des données et RGPD"),
    ("DEMO.md", "VoltPredict — Scénario de démonstration"),
    ("ARCHITECTURE.md", "VoltPredict — Architecture"),
    ("CATALOG.md", "VoltPredict — Catalogue de données"),
]

INLINE_RE = re.compile(r"(\*\*[^*]+\*\*|\*[^*]+\*|`[^`]+`)")


def add_inline(paragraph, text: str) -> None:
    """Ajoute du texte en interpretant **gras**, *italique* et `code`."""
    text = text.replace("\\|", "|")
    for token in INLINE_RE.split(text):
        if not token:
            continue
        if token.startswith("**") and token.endswith("**") and len(token) > 4:
            # Un `code` peut etre imbrique dans du gras : on retire les backticks
            # pour ne jamais les afficher dans le document final.
            run = paragraph.add_run(token[2:-2].replace("`", ""))
            run.bold = True
        elif token.startswith("`") and token.endswith("`") and len(token) > 2:
            run = paragraph.add_run(token[1:-1])
            run.font.name = "Consolas"
            run.font.size = Pt(9)
        elif token.startswith("*") and token.endswith("*") and len(token) > 2:
            run = paragraph.add_run(token[1:-1].replace("`", ""))
            run.italic = True
        else:
            paragraph.add_run(token.replace("`", ""))


def shade(cell, hex_color: str) -> None:
    tc_pr = cell._tc.get_or_add_tcPr()
    shd = OxmlElement("w:shd")
    shd.set(qn("w:val"), "clear")
    shd.set(qn("w:fill"), hex_color)
    tc_pr.append(shd)


def add_table(doc, rows: list[list[str]]) -> None:
    if not rows:
        return
    header, body = rows[0], rows[1:]
    table = doc.add_table(rows=1, cols=len(header))
    table.style = "Table Grid"
    table.autofit = True
    for index, value in enumerate(header):
        cell = table.rows[0].cells[index]
        cell.text = ""
        paragraph = cell.paragraphs[0]
        if value:
            add_inline(paragraph, value if "**" in value else f"**{value}**")
        paragraph.paragraph_format.space_after = Pt(0)
        paragraph.paragraph_format.line_spacing = 1.0
        for run in paragraph.runs:
            run.font.size = Pt(5.4) if _COMPACT else Pt(9)
            run.font.color.rgb = RGBColor(0x0F, 0x17, 0x2A)
        shade(cell, "E2E8F0")
    for row in body:
        cells = table.add_row().cells
        for index, value in enumerate(row[: len(header)]):
            cells[index].text = ""
            paragraph = cells[index].paragraphs[0]
            paragraph.paragraph_format.space_after = Pt(0)
            paragraph.paragraph_format.line_spacing = 1.0
            add_inline(paragraph, value)
            for run in paragraph.runs:
                run.font.size = Pt(5.4) if _COMPACT else Pt(9)
    if _COMPACT:
        doc.paragraphs[-1].paragraph_format.space_after = Pt(0)
        spacer = doc.add_paragraph()
        spacer.paragraph_format.space_after = Pt(0)
        spacer.paragraph_format.line_spacing = 1.0
        for run in spacer.runs:
            run.font.size = Pt(2)
    else:
        doc.add_paragraph()


def add_code(doc, lines: list[str]) -> None:
    paragraph = doc.add_paragraph()
    paragraph.paragraph_format.left_indent = Cm(0.4)
    paragraph.paragraph_format.space_after = Pt(6)
    run = paragraph.add_run("\n".join(lines))
    run.font.name = "Consolas"
    run.font.size = Pt(6.0) if _COMPACT else Pt(8.5)
    run.font.color.rgb = RGBColor(0x1F, 0x29, 0x37)


def setup_styles(doc) -> None:
    styles = doc.styles
    normal = styles["Normal"]
    normal.font.name = "Calibri"
    normal.font.size = Pt(10.5)
    normal.paragraph_format.space_after = Pt(4)
    normal.paragraph_format.line_spacing = 1.08
    for name, size in (("Title", 24), ("Heading 1", 16), ("Heading 2", 13), ("Heading 3", 11.5)):
        style = styles[name]
        style.font.name = "Calibri"
        style.font.size = Pt(size)
        style.font.bold = True
        style.font.color.rgb = RGBColor(0x0F, 0x17, 0x2A)
    for section in doc.sections:
        section.top_margin = Cm(2.0)
        section.bottom_margin = Cm(2.0)
        section.left_margin = Cm(2.0)
        section.right_margin = Cm(2.0)
    if _COMPACT:
        normal.font.size = Pt(6.8)
        normal.paragraph_format.space_after = Pt(1.0)
        normal.paragraph_format.line_spacing = 1.0
        for name, size in (("Title", 13), ("Heading 1", 10), ("Heading 2", 8.8), ("Heading 3", 8)):
            style = styles[name]
            style.font.size = Pt(size)
            style.paragraph_format.space_before = Pt(3)
            style.paragraph_format.space_after = Pt(1)
            style.paragraph_format.line_spacing = 1.0
        for style_name in ("List Bullet", "List Bullet 2", "List Number"):
            style = styles[style_name]
            style.font.size = Pt(6.8)
            style.paragraph_format.space_after = Pt(0.5)
            style.paragraph_format.line_spacing = 1.0
        for section in doc.sections:
            section.top_margin = Cm(0.8)
            section.bottom_margin = Cm(0.7)
            section.left_margin = Cm(0.9)
            section.right_margin = Cm(0.9)


def convert(md_name: str, docx_name: str, title: str) -> str:
    global _COMPACT
    _COMPACT = md_name in COMPACT_FILES
    source = os.path.join(DOCS_DIR, md_name)
    target = os.path.join(DOCS_DIR, docx_name)
    with open(source, encoding="utf-8") as handle:
        lines = handle.read().splitlines()

    doc = Document()
    setup_styles(doc)
    doc.core_properties.title = title
    doc.core_properties.author = "Mazine CHATER — G1 IADATA — EMSI Moulay Youssef"

    index = 0
    first_heading_seen = False
    while index < len(lines):
        raw = lines[index]
        line = raw.rstrip()
        stripped = line.strip()

        # --- blocs de code -------------------------------------------------
        if stripped.startswith("```"):
            index += 1
            block = []
            while index < len(lines) and not lines[index].strip().startswith("```"):
                block.append(lines[index])
                index += 1
            index += 1
            add_code(doc, block)
            continue

        # --- tableaux ------------------------------------------------------
        if stripped.startswith("|") and stripped.count("|") >= 2:
            rows = []
            while index < len(lines) and lines[index].strip().startswith("|"):
                candidate = lines[index].strip().strip("|")
                cells = [cell.strip() for cell in re.split(r"(?<!\\)\|", candidate)]
                if all(re.fullmatch(r":?-{2,}:?", cell) for cell in cells if cell):
                    index += 1
                    continue
                rows.append(cells)
                index += 1
            add_table(doc, rows)
            continue

        # --- images --------------------------------------------------------
        image = re.match(r"!\[(.*?)\]\((.*?)\)", stripped)
        if image:
            alt, path = image.group(1), image.group(2)
            full = os.path.join(DOCS_DIR, path)
            if os.path.exists(full):
                doc.add_picture(full, width=Cm(PAGE_WIDTH_CM))
                doc.paragraphs[-1].alignment = WD_ALIGN_PARAGRAPH.CENTER
                caption = doc.add_paragraph()
                caption.alignment = WD_ALIGN_PARAGRAPH.CENTER
                run = caption.add_run(alt)
                run.italic = True
                run.font.size = Pt(9)
            else:
                doc.add_paragraph(f"[image absente : {path}]")
            index += 1
            continue

        # --- titres --------------------------------------------------------
        heading = re.match(r"^(#{1,4})\s+(.*)$", stripped)
        if heading:
            level = len(heading.group(1))
            text = heading.group(2)
            if level == 1 and not first_heading_seen:
                first_heading_seen = True
                paragraph = doc.add_paragraph(style="Title")
                add_inline(paragraph, text)
                paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
            else:
                doc.add_heading(re.sub(r"\*\*|\*|`", "", text), level=min(level - 1, 3))
                first_heading_seen = True
            index += 1
            continue

        # --- citations / notes --------------------------------------------
        if stripped.startswith(">"):
            # Une citation peut etre repliee sur plusieurs lignes : on la recolle
            # avant de parser le markdown inline, sinon **gras** et `code` restent bruts.
            parts = []
            while index < len(lines) and lines[index].strip().startswith(">"):
                parts.append(lines[index].strip().lstrip("> ").strip())
                index += 1
            paragraph = doc.add_paragraph()
            paragraph.paragraph_format.left_indent = Cm(0.6)
            add_inline(paragraph, " ".join(part for part in parts if part))
            for run in paragraph.runs:
                run.italic = True
                run.font.size = Pt(6.5) if _COMPACT else Pt(9.5)
                run.font.color.rgb = RGBColor(0x47, 0x55, 0x69)
            continue

        # --- listes --------------------------------------------------------
        bullet = re.match(r"^(\s*)[-*]\s+(.*)$", raw)
        if bullet:
            indent = len(bullet.group(1))
            style = "List Bullet" if indent < 2 else "List Bullet 2"
            paragraph = doc.add_paragraph(style=style)
            if _COMPACT:
                paragraph.paragraph_format.left_indent = Cm(0.38)
                paragraph.paragraph_format.first_line_indent = Cm(-0.26)
                paragraph.paragraph_format.space_after = Pt(0.5)
                paragraph.paragraph_format.line_spacing = 1.0
            add_inline(paragraph, bullet.group(2))
            index += 1
            continue

        numbered = re.match(r"^\s*\d+\.\s+(.*)$", raw)
        if numbered:
            paragraph = doc.add_paragraph(style="List Number")
            add_inline(paragraph, numbered.group(1))
            index += 1
            continue

        # --- separateurs / lignes vides ------------------------------------
        if stripped in {"---", "***", "___"}:
            index += 1
            continue
        if not stripped:
            index += 1
            continue

        # --- paragraphe ----------------------------------------------------
        paragraph = doc.add_paragraph()
        paragraph.alignment = WD_ALIGN_PARAGRAPH.JUSTIFY
        add_inline(paragraph, stripped)
        index += 1

    doc.save(target)
    return target


def main() -> int:
    for md_name, title in DOCUMENTS:
        docx_name = md_name.replace(".md", ".docx")
        path = convert(md_name, docx_name, title)
        print(f"[docs] {os.path.basename(path)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
