"""Records the terminal demo shown in the README: runs the real commands and writes docs/demo.svg.

python scripts/record_demo.py
"""

import html
import os
import pathlib
import re
import subprocess
import sys
import textwrap

ROOT = pathlib.Path(__file__).resolve().parent.parent
PY = sys.executable
TITLE = "netlab: reliable UDP and TCP chat"
ALLOW_FAILURE = False

# (what the terminal shows, the real command to run)
STEPS = [
    (
        "python -m netlab.reliable_udp demo --loss 0.2 --corrupt 0.1",
        [PY, "-m", "netlab.reliable_udp", "demo", "--loss", "0.2", "--corrupt", "0.1"],
    ),
    ("python -m netlab.chat demo", [PY, "-m", "netlab.chat", "demo"]),
    ("python -m pytest", [PY, "-m", "pytest", "-p", "no:cacheprovider"]),
]

# ----------------------------------------------------------------------------------------------
# Renderer: turns (command, output) pairs into an animated terminal SVG. GitHub plays it inline.
# ----------------------------------------------------------------------------------------------
CHAR_W, LINE_H, PAD, TOP = 8.4, 21, 20, 44
GREEN_WORDS = re.compile(r"\b(OK|PASS|passed|match(es)?|intact|SAFE|blocked|rejected|0 failures)\b")
RED_WORDS = re.compile(r"\b(FAIL(ED)?|VULNERABLE|BROKEN|CRACKED)\b")


def wrap(text, cols=100):
    """Long output lines are wrapped (with a small indent) so the recording stays a readable width."""
    out = []
    for line in text.split("\n"):
        if len(line) <= cols:
            out.append(line)
            continue
        indent = " " * (len(line) - len(line.lstrip()))
        out += textwrap.wrap(line, cols, subsequent_indent=indent + "  ", break_long_words=False)
    return "\n".join(out)


def run(argv):
    env = {**os.environ, "PYTHONIOENCODING": "utf-8", "NO_COLOR": "1"}
    done = subprocess.run(argv, cwd=ROOT, capture_output=True, text=True, timeout=300, env=env)
    text = wrap((done.stdout + done.stderr).replace("\r\n", "\n").rstrip("\n"))
    if done.returncode != 0 and not ALLOW_FAILURE:
        sys.exit(f"command failed ({done.returncode}): {' '.join(argv)}\n{text}")
    return text


def render(blocks, title):
    timeline, t = [], 0.7
    for command, output in blocks:
        typing = len(command) * 0.04
        timeline.append(("cmd", "$ " + command, t, typing))
        t += typing + 0.6
        for line in output.split("\n"):
            timeline.append(("out", line, t, 0))
            t += 0.07 if line.strip() else 0.04
        t += 1.4
    total = t + 4.0
    chars = max(len(line) for _, line, _, _ in timeline)
    width, height = int(chars * CHAR_W + 2 * PAD), TOP + PAD + len(timeline) * LINE_H
    css, body = [], []
    for i, (kind, line, start, dur) in enumerate(timeline):
        y = TOP + (i + 1) * LINE_H - 6
        a, b = start / total * 100, (start + dur) / total * 100
        color = (
            "#e6edf3"
            if kind == "cmd"
            else ("#3fb950" if GREEN_WORDS.search(line) else "#f85149" if RED_WORDS.search(line) else "#c9d1d9")
        )
        if not line.strip():
            continue
        text = (
            f'<text x="{PAD}" y="{y}" fill="{color}" textLength="{len(line) * CHAR_W:.1f}" '
            f'lengthAdjust="spacingAndGlyphs" xml:space="preserve"{{attr}}>{html.escape(line)}</text>'
        )
        if kind == "cmd":
            css.append(
                f"@keyframes r{i}{{0%,{a:.3f}%{{transform:scaleX(0);animation-timing-function:steps({len(line)},end)}}"
                f"{b:.3f}%,100%{{transform:scaleX(1)}}}}.r{i}{{transform-box:fill-box;transform-origin:left;"
                f"animation:r{i} {total:.2f}s infinite}}"
            )
            body.append(
                f'<clipPath id="c{i}"><rect class="r{i}" x="{PAD}" y="{y - 16}" width="{len(line) * CHAR_W:.1f}" height="{LINE_H}"/></clipPath>'
            )
            body.append(text.format(attr=f' clip-path="url(#c{i})" font-weight="600"'))
        else:
            css.append(
                f"@keyframes o{i}{{0%,{a:.3f}%{{opacity:0}}{a + 0.01:.3f}%,100%{{opacity:1}}}}.o{i}{{animation:o{i} {total:.2f}s infinite}}"
            )
            body.append(text.format(attr=f' class="o{i}"'))
    return (
        f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" viewBox="0 0 {width} {height}" '
        f'role="img" aria-label="{html.escape(title)}">\n<title>{html.escape(title)}</title>\n'
        f'<style>text{{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,"Liberation Mono",monospace;font-size:14px}}'
        f'{"".join(css)}</style>\n<rect width="{width}" height="{height}" rx="10" fill="#0d1117"/>\n'
        f'<rect width="{width}" height="32" rx="10" fill="#161b22"/><rect y="22" width="{width}" height="10" fill="#161b22"/>\n'
        '<circle cx="20" cy="16" r="6" fill="#ff5f56"/><circle cx="40" cy="16" r="6" fill="#ffbd2e"/><circle cx="60" cy="16" r="6" fill="#27c93f"/>\n'
        f'<text x="{width / 2:.0f}" y="21" fill="#8b949e" text-anchor="middle" style="font-size:12px">{html.escape(title)}</text>\n'
        + "\n".join(body)
        + "\n</svg>\n"
    )


def main():
    blocks = [(shown, run(argv)) for shown, argv in STEPS]
    out = ROOT / "docs" / "demo.svg"
    out.parent.mkdir(exist_ok=True)
    out.write_text(render(blocks, TITLE), encoding="utf-8")
    print(f"wrote {out.relative_to(ROOT)} ({out.stat().st_size // 1024} KB)")


if __name__ == "__main__":
    main()
