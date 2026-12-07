#!/usr/bin/env python3
"""Render a Markdown file with Mermaid diagrams to PDF.

    python md2pdf.py <file_path>

Pipeline:
  1. Extract each ```mermaid block from a COPY of the source.
  2. Render each to a standalone SVG via mermaid-cli (mmdc), using a pinned
     light theme from a config file -- NOT the %%{init}%% directives in the
     source, which exist to adapt to an unknown light/dark background and are
     the wrong choice for a PDF, where the background is known and fixed.
  3. Replace each block with an <img> reference to its SVG.
  4. Convert the rewritten Markdown to PDF with Chromium headless.
  5. Delete the intermediate files, but only after the PDF is confirmed written.

The source file is never modified.
"""

import argparse
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

# --------------------------------------------------------------------------
# PDF theme. A PDF has exactly one background, so pin it and take the full
# contrast (~15:1) instead of the ~4:1 ceiling a theme-agnostic palette pays
# for. To render a dark PDF, swap these and PAGE_CSS's body colors together.
# --------------------------------------------------------------------------
MERMAID_CONFIG = """{
  "theme": "base",
  "themeVariables": {
    "background": "#ffffff",
    "primaryColor": "#f6f8fa",
    "primaryTextColor": "#1a1a1a",
    "primaryBorderColor": "#2a2a2a",
    "lineColor": "#2a2a2a",
    "secondaryColor": "#eef1f4",
    "tertiaryColor": "#f6f8fa",
    "tertiaryTextColor": "#1a1a1a",
    "clusterBkg": "#f0f2f5",
    "clusterBorder": "#2a2a2a",
    "edgeLabelBackground": "#ffffff",
    "attributeBackgroundColorOdd": "#ffffff",
    "attributeBackgroundColorEven": "#f6f8fa",
    "fontFamily": "ui-sans-serif, system-ui, sans-serif"
  },
  "flowchart": { "useMaxWidth": true, "htmlLabels": true },
  "er": { "useMaxWidth": true }
}
"""

PAGE_CSS = """
@page { size: A4; margin: 18mm 16mm; }
body {
  background: #ffffff; color: #1a1a1a;
  font-family: ui-sans-serif, system-ui, -apple-system, sans-serif;
  font-size: 10.5pt; line-height: 1.55; max-width: none;
}
code, pre, kbd { font-family: ui-monospace, "SF Mono", Menlo, monospace; }
pre {
  background: #f6f8fa; border: 1px solid #d8dee4; border-radius: 5px;
  padding: 9px 11px; font-size: 8.6pt; line-height: 1.45;
  white-space: pre-wrap; word-wrap: break-word;
  page-break-inside: avoid;
}
code { background: #f0f2f5; padding: 1px 4px; border-radius: 3px; font-size: 0.9em; }
pre code { background: none; padding: 0; font-size: inherit; }
h1, h2, h3, h4 { page-break-after: avoid; line-height: 1.25; }
h1 { font-size: 20pt; border-bottom: 2px solid #d8dee4; padding-bottom: 5px; }
h2 { font-size: 15pt; border-bottom: 1px solid #e2e6ea; padding-bottom: 3px; margin-top: 1.7em; }
h3 { font-size: 12pt; }
table { border-collapse: collapse; width: 100%; font-size: 8.8pt; page-break-inside: avoid; }
th, td { border: 1px solid #d8dee4; padding: 4px 7px; text-align: left; vertical-align: top; }
th { background: #f0f2f5; font-weight: 600; }
blockquote {
  border-left: 3px solid #b8c0c8; margin-left: 0;
  padding: 2px 0 2px 13px; color: #43484d;
}
/* Diagrams.
   A single global cap cannot serve both shapes: a wide flowchart constrained
   to the portrait column shrinks to illegibility, while a tall ER diagram
   needs more vertical room than one portrait page allows. So each figure is
   classed by its own aspect ratio and given a page orientation to match. */
@page landscape-fig { size: A4 landscape; margin: 14mm; }

.mermaid-figure {
  page-break-inside: avoid; text-align: center; margin: 1.3em 0;
}
.mermaid-figure img { height: auto; }

/* Tall / square: own portrait page, use its full height. */
.fig-tall {
  page-break-before: always; page-break-after: always;
}
.fig-tall img { max-width: 100%; max-height: 248mm; }

/* Wide: own LANDSCAPE page, so width is the 269mm long edge, not 178mm. */
.fig-wide {
  page: landscape-fig;
  page-break-before: always; page-break-after: always;
}
.fig-wide img { max-width: 100%; max-height: 180mm; }

/* Small enough to sit inline with the prose. */
.fig-inline img { max-width: 100%; max-height: 110mm; }
a { color: #0a52c4; text-decoration: none; }
hr { border: none; border-top: 1px solid #e2e6ea; margin: 1.6em 0; }
"""

HTML_SHELL = """<!doctype html>
<html><head><meta charset="utf-8"><title>{title}</title>
<style>{css}</style></head><body>{body}</body></html>
"""

MERMAID_BLOCK = re.compile(r"^[ \t]*```+[ \t]*mermaid[ \t]*\n(.*?)^[ \t]*```+[ \t]*$",
                           re.S | re.M)


def die(msg, code=1):
    print(f"error: {msg}", file=sys.stderr)
    sys.exit(code)


def find_tool(*names):
    for n in names:
        p = shutil.which(n)
        if p:
            return p
    return None


def run(cmd, what, **kw):
    try:
        r = subprocess.run(cmd, capture_output=True, text=True, **kw)
    except FileNotFoundError:
        die(f"{what}: {cmd[0]} not found")
    if r.returncode != 0:
        tail = (r.stderr or r.stdout or "").strip().splitlines()[-12:]
        die(f"{what} failed (exit {r.returncode}):\n  " + "\n  ".join(tail))
    return r


def extract_blocks(text):
    """Pull out mermaid blocks; return (text_with_placeholders, [sources])."""
    sources = []

    def repl(m):
        src = m.group(1)
        # Strip any %%{init}%% directive: it is tuned for an unknown
        # light/dark background, and would override the PDF config below.
        src = re.sub(r"%%\{\s*init\s*:.*?\}%%[ \t]*\n?", "", src, flags=re.S)
        # `\n` in labels is deprecated Mermaid and renders literally in
        # current versions. Convert to <br/> for the PDF only.
        src = re.sub(r"(?<!\\)\\n", "<br/>", src)
        sources.append(src.strip() + "\n")
        return f"\n@@MERMAID_{len(sources) - 1}@@\n"

    return MERMAID_BLOCK.sub(repl, text), sources


def render_svgs(sources, work, mmdc):
    """Render each block to its own SVG. Returns list of Paths."""
    cfg = work / "mermaid-config.json"
    cfg.write_text(MERMAID_CONFIG, encoding="utf-8")
    pf = work / "puppeteer.json"
    pf.write_text('{"args":["--no-sandbox","--disable-dev-shm-usage"]}\n',
                  encoding="utf-8")

    out = []
    for i, src in enumerate(sources):
        mmd = work / f"diagram_{i:02d}.mmd"
        svg = work / f"diagram_{i:02d}.svg"
        mmd.write_text(src, encoding="utf-8")
        print(f"  [{i + 1}/{len(sources)}] rendering {svg.name} ...")
        run([mmdc, "-i", str(mmd), "-o", str(svg),
             "-c", str(cfg), "-p", str(pf), "-b", "white"],
            f"mermaid render of block {i + 1}")
        if not svg.is_file() or svg.stat().st_size == 0:
            die(f"block {i + 1} produced no SVG")
        out.append(svg)
    return out


def svg_aspect(path):
    """(width, height) from an SVG viewBox; (None, None) if unreadable."""
    try:
        head = path.read_text(encoding="utf-8", errors="replace")[:2000]
        m = re.search(r'viewBox="([\d.\-]+)\s+([\d.\-]+)\s+([\d.]+)\s+([\d.]+)"',
                      head)
        if m:
            return float(m.group(3)), float(m.group(4))
    except OSError:
        pass
    return None, None


def figure_class(path):
    """Pick a layout class from the diagram's shape.

    Thresholds come from how A4 constrains each shape: the portrait text
    column is ~178mm wide and ~248mm tall, landscape ~269x180mm.
    """
    w, h = svg_aspect(path)
    if not w or not h:
        return "fig-tall"            # safe default: its own full page
    ratio = w / h
    if ratio >= 1.5:
        return "fig-wide"            # landscape page
    if h <= 900 and w <= 1100:
        return "fig-inline"          # small enough to stay in the flow
    return "fig-tall"


def to_html(md_text, svgs, title, work):
    """Markdown -> HTML, with diagram placeholders swapped for <img>."""
    try:
        import markdown  # type: ignore
    except ImportError:
        die("missing dependency: python -m pip install markdown pymdown-extensions")

    html = markdown.markdown(
        md_text,
        extensions=["tables", "fenced_code", "codehilite", "toc", "sane_lists",
                    "pymdownx.tilde", "pymdownx.betterem"],
        extension_configs={"codehilite": {"noclasses": True,
                                          "guess_lang": False,
                                          "pygments_style": "friendly"}},
    )

    for i, svg in enumerate(svgs):
        cls = figure_class(svg)
        w, h = svg_aspect(svg)
        print(f"  diagram {i + 1}: {int(w or 0)}x{int(h or 0)} -> {cls}")
        fig = (f'<div class="mermaid-figure {cls}">'
               f'<img src="{svg.as_uri()}" alt="diagram {i + 1}"></div>')
        for form in (f"<p>@@MERMAID_{i}@@</p>", f"@@MERMAID_{i}@@"):
            if form in html:
                html = html.replace(form, fig)
                break
        else:
            print(f"  warning: placeholder {i} not found in HTML", file=sys.stderr)

    path = work / "document.html"
    path.write_text(HTML_SHELL.format(title=title, css=PAGE_CSS, body=html),
                    encoding="utf-8")
    return path


def html_to_pdf(html_path, pdf_path, chrome):
    r = run([chrome, "--headless", "--disable-gpu", "--no-sandbox",
             "--no-pdf-header-footer", "--virtual-time-budget=25000",
             f"--print-to-pdf={pdf_path}", html_path.as_uri()],
            "Chromium PDF export")
    # Chromium exits 0 even when the page never loaded, so check the log.
    log = (r.stderr or "") + (r.stdout or "")
    if "ERR_FILE_NOT_FOUND" in log or "Page load failed" in log:
        hint = ""
        if "/snap/" in chrome:
            hint = ("\n  This Chromium is a snap and cannot read files outside "
                    "$HOME.\n  Pass --work-dir under your home directory, or "
                    "install the deb build.")
        die(f"Chromium could not load {html_path}{hint}")


def workspace_root():
    """Where intermediates live.

    NOT the system temp dir: a snap-packaged Chromium (/snap/bin/chromium) runs
    under confinement with a private /tmp, so a file:// URL under /tmp fails
    with ERR_FILE_NOT_FOUND -- and Chromium still exits 0, so the failure is
    silent. A dir under $HOME is visible to both snap and deb builds.
    """
    root = Path.home() / ".cache" / "md2pdf"
    root.mkdir(parents=True, exist_ok=True)
    return root


def cleanup(work, created_by_us):
    """Remove the work tree -- only if we created it and it looks like ours.

    Deliberately narrow: this script runs inside a repo holding gigabytes of
    unregenerable data, so it refuses to recurse into anything it did not make.
    """
    if not created_by_us:
        print(f"  (kept intermediates: {work})")
        return
    try:
        work = work.resolve()
        root = workspace_root().resolve()
        # Must be a real dir under our own cache root, not a symlink out of it.
        if not work.is_dir() or work.is_symlink() or root not in work.parents:
            print(f"  warning: refusing to remove unexpected path {work}",
                  file=sys.stderr)
            return
        # Must contain only the file types we generate.
        allowed = {".mmd", ".svg", ".json", ".html"}
        strays = [p for p in work.rglob("*")
                  if p.is_file() and p.suffix.lower() not in allowed]
        if strays:
            print(f"  warning: unexpected files present, keeping {work}",
                  file=sys.stderr)
            return
        shutil.rmtree(work)
        print("  intermediates removed")
    except OSError as e:
        print(f"  warning: cleanup failed ({e}); left {work}", file=sys.stderr)


def main():
    ap = argparse.ArgumentParser(
        description="Markdown (with Mermaid) -> PDF, with pinned diagram theme.")
    ap.add_argument("file_path", help="source .md file (never modified)")
    ap.add_argument("-o", "--output", help="output PDF (default: <input>.pdf)")
    ap.add_argument("--keep", action="store_true",
                    help="keep intermediate .mmd/.svg/.html for inspection")
    ap.add_argument("--work-dir", help="use this dir for intermediates (implies --keep)")
    args = ap.parse_args()

    src = Path(args.file_path).expanduser()
    if not src.is_file():
        die(f"no such file: {src}")
    pdf = Path(args.output).expanduser() if args.output else src.with_suffix(".pdf")

    mmdc = find_tool("mmdc")
    if not mmdc:
        die("mmdc not found. Install with:\n"
            "  npm install -g @mermaid-js/mermaid-cli")
    chrome = find_tool("chromium", "chromium-browser", "google-chrome",
                       "google-chrome-stable", "chrome")
    if not chrome:
        die("no Chromium/Chrome found (needed for PDF export).\n"
            "  Debian/Ubuntu: sudo apt install chromium")

    text = src.read_text(encoding="utf-8")
    md_text, sources = extract_blocks(text)
    print(f"{src.name}: {len(sources)} mermaid block(s)")

    if args.work_dir:
        work, ours = Path(args.work_dir).expanduser(), False
        work.mkdir(parents=True, exist_ok=True)
    else:
        work, ours = Path(tempfile.mkdtemp(prefix="run-", dir=workspace_root())), True

    ok = False
    try:
        svgs = render_svgs(sources, work, mmdc) if sources else []
        html = to_html(md_text, svgs, src.stem, work)
        print("  exporting PDF ...")
        html_to_pdf(html, pdf, chrome)
        # Only treat it as done once the PDF really exists with content;
        # this gate is what guards the cleanup below.
        if not pdf.is_file() or pdf.stat().st_size < 1024:
            die("Chromium reported success but no usable PDF was written")
        ok = True
        print(f"wrote {pdf}  ({pdf.stat().st_size / 1_048_576:.2f} MB)")
    finally:
        if ok and not args.keep:
            cleanup(work, ours)
        elif not ok:
            print(f"  intermediates kept for debugging: {work}", file=sys.stderr)
        else:
            print(f"  intermediates kept: {work}")


if __name__ == "__main__":
    main()
