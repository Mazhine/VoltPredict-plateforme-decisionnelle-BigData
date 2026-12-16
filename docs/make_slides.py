#!/usr/bin/env python3
"""Genere le support de soutenance .pptx a partir de docs/SOUTENANCE.md.

Chaque section `## Slide N — Titre` devient une diapositive 16:9. Le contenu
reconnu : listes a puces, tableaux, images et citations (placees en notes
orateur).

Usage : python docs/make_slides.py
Sortie : docs/SOUTENANCE.pptx
"""
from __future__ import annotations

import os
import re

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.text import PP_ALIGN
from pptx.util import Emu, Inches, Pt

DOCS_DIR = os.path.dirname(os.path.abspath(__file__))
SOURCE = os.path.join(DOCS_DIR, "SOUTENANCE.md")
TARGET = os.path.join(DOCS_DIR, "SOUTENANCE.pptx")

DARK = RGBColor(0x0F, 0x17, 0x2A)
BLUE = RGBColor(0x1D, 0x4E, 0xD8)
GREY = RGBColor(0x47, 0x55, 0x69)
LIGHT = RGBColor(0xF1, 0xF5, 0xF9)
WHITE = RGBColor(0xFF, 0xFF, 0xFF)

SLIDE_W = Inches(13.333)
SLIDE_H = Inches(7.5)


def parse_slides(text: str):
    blocks = re.split(r"^## Slide \d+[^\n]*\n", text, flags=re.MULTILINE)
    headers = re.findall(r"^## Slide \d+\s*[—:-]\s*(.+)$", text, flags=re.MULTILINE)
    slides = []
    for header, body in zip(headers, blocks[1:]):
        slides.append({"title": header.strip(), "body": body})
    return slides


def parse_body(body: str):
    """Retourne (bullets, tables, images, paragraphs, notes)."""
    bullets, tables, images, paragraphs, notes = [], [], [], [], []
    lines = body.splitlines()
    index = 0
    while index < len(lines):
        raw = lines[index]
        stripped = raw.strip()
        if not stripped or stripped in {"---"}:
            index += 1
            continue
        if stripped.startswith("|"):
            rows = []
            while index < len(lines) and lines[index].strip().startswith("|"):
                cells = [c.strip() for c in lines[index].strip().strip("|").split("|")]
                if not all(re.fullmatch(r":?-{2,}:?", c) for c in cells if c):
                    rows.append(cells)
                index += 1
            tables.append(rows)
            continue
        image = re.match(r"!\[(.*?)\]\((.*?)\)", stripped)
        if image:
            images.append(image.group(2))
            index += 1
            continue
        if stripped.startswith(">"):
            notes.append(stripped.lstrip("> ").replace("*", "").strip())
            index += 1
            continue
        bullet = re.match(r"^[-*]\s+(.*)$", stripped)
        if bullet:
            bullets.append(bullet.group(1))
            index += 1
            continue
        paragraphs.append(stripped)
        index += 1
    return bullets, tables, images, paragraphs, notes


def clean(text: str) -> str:
    text = text.replace("**", "").replace("`", "")
    text = re.sub(r"(?<!\*)\*(?!\*)", "", text)
    return text.strip()


def add_slide_frame(prs, title: str):
    slide = prs.slides.add_slide(prs.slide_layouts[6])
    background = slide.shapes.add_shape(1, 0, 0, SLIDE_W, SLIDE_H)
    background.fill.solid()
    background.fill.fore_color.rgb = WHITE
    background.line.fill.background()

    band = slide.shapes.add_shape(1, 0, 0, SLIDE_W, Inches(0.95))
    band.fill.solid()
    band.fill.fore_color.rgb = DARK
    band.line.fill.background()

    accent = slide.shapes.add_shape(1, 0, Inches(0.95), SLIDE_W, Inches(0.06))
    accent.fill.solid()
    accent.fill.fore_color.rgb = BLUE
    accent.line.fill.background()

    frame = slide.shapes.add_textbox(Inches(0.55), Inches(0.16), SLIDE_W - Inches(1.1), Inches(0.7))
    paragraph = frame.text_frame.paragraphs[0]
    paragraph.text = clean(title)
    paragraph.font.size = Pt(26)
    paragraph.font.bold = True
    paragraph.font.color.rgb = WHITE
    frame.text_frame.word_wrap = True
    return slide


def add_bullets(slide, bullets, top=1.35, height=5.5, size=17):
    box = slide.shapes.add_textbox(Inches(0.65), Inches(top), SLIDE_W - Inches(1.3), Inches(height))
    frame = box.text_frame
    frame.word_wrap = True
    for position, bullet in enumerate(bullets):
        paragraph = frame.paragraphs[0] if position == 0 else frame.add_paragraph()
        paragraph.text = "•  " + clean(bullet)
        paragraph.font.size = Pt(size)
        paragraph.font.color.rgb = DARK
        paragraph.space_after = Pt(10)
    return box


def add_table(slide, rows, top=1.45, size=12):
    if not rows:
        return
    columns = max(len(row) for row in rows)
    row_height = Inches(0.42)
    width = SLIDE_W - Inches(1.3)
    shape = slide.shapes.add_table(len(rows), columns, Inches(0.65), Inches(top),
                                   width, row_height * len(rows))
    table = shape.table
    for row_index, row in enumerate(rows):
        for col_index in range(columns):
            cell = table.cell(row_index, col_index)
            cell.text = clean(row[col_index]) if col_index < len(row) else ""
            for paragraph in cell.text_frame.paragraphs:
                paragraph.font.size = Pt(size)
                paragraph.font.bold = row_index == 0
                paragraph.font.color.rgb = WHITE if row_index == 0 else DARK
            cell.fill.solid()
            cell.fill.fore_color.rgb = DARK if row_index == 0 else LIGHT
    return shape


def add_image(slide, path, caption=""):
    full = os.path.join(DOCS_DIR, path)
    if not os.path.exists(full):
        add_bullets(slide, [f"[image absente : {path}]"])
        return
    max_w, max_h = Inches(12.05), Inches(5.05)
    picture = slide.shapes.add_picture(full, Inches(0.65), Inches(1.25), width=max_w)
    if picture.height > max_h:
        ratio = max_h / picture.height
        picture.height = int(picture.height * ratio)
        picture.width = int(picture.width * ratio)
    picture.left = int((SLIDE_W - picture.width) / 2)
    if caption:
        box = slide.shapes.add_textbox(Inches(0.65), Inches(6.55), SLIDE_W - Inches(1.3), Inches(0.4))
        paragraph = box.text_frame.paragraphs[0]
        paragraph.text = caption
        paragraph.font.size = Pt(11)
        paragraph.font.italic = True
        paragraph.font.color.rgb = GREY
        paragraph.alignment = PP_ALIGN.CENTER


def main() -> int:
    with open(SOURCE, encoding="utf-8") as handle:
        text = handle.read()

    prs = Presentation()
    prs.core_properties.author = "Mazine CHATER — G1 IADATA — EMSI Moulay Youssef"
    prs.core_properties.title = "VoltPredict — Support de soutenance"
    prs.slide_width = SLIDE_W
    prs.slide_height = SLIDE_H

    for number, slide_spec in enumerate(parse_slides(text), start=1):
        bullets, tables, images, paragraphs, notes = parse_body(slide_spec["body"])
        slide = add_slide_frame(prs, slide_spec["title"])

        if images:
            caption = clean(paragraphs[-1]) if paragraphs else ""
            add_image(slide, images[0], caption)
        elif tables:
            lead = [clean(p) for p in paragraphs if not p.startswith("**")][:2]
            top = 1.35
            if lead:
                add_bullets(slide, lead, top=1.3, height=0.9, size=15)
                top = 2.15
            add_table(slide, tables[0], top=top)
            remaining = [clean(p) for p in paragraphs if p not in lead and p]
            if remaining:
                add_bullets(slide, remaining, top=4.9, height=2.0, size=13)
        else:
            content = [clean(b) for b in bullets] or [clean(p) for p in paragraphs]
            add_bullets(slide, content)

        if notes:
            frame = slide.notes_slide.notes_text_frame
            frame.text = "\n".join(notes)

        # numero de diapositive discret
        badge = slide.shapes.add_textbox(SLIDE_W - Inches(1.1), SLIDE_H - Inches(0.55),
                                         Inches(0.8), Inches(0.35))
        paragraph = badge.text_frame.paragraphs[0]
        paragraph.text = f"{number}"
        paragraph.font.size = Pt(11)
        paragraph.font.color.rgb = GREY
        paragraph.alignment = PP_ALIGN.RIGHT

    prs.save(TARGET)
    print(f"[slides] {TARGET} ({len(prs.slides.__iter__.__self__._sldIdLst)} diapositives)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
