"""Run partitionproof on the example topics and draw its real output as PNG files.

pip install . pillow==12.0.0
python tools/screenshots.py            # macOS: uses the Menlo font that comes with the system
"""

import os
import pty
import re
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

ROOT = Path(__file__).resolve().parent.parent
IMAGES = ROOT / "docs" / "images"
FONT = "/System/Library/Fonts/Menlo.ttc"
THEMES = {
    "dark": {"back": "#0d1117", "text": "#e6edf3", "31;1": "#ff7b72", "32;1": "#7ee787", "dim": "#9198a1"},
    "light": {"back": "#ffffff", "text": "#1f2328", "31;1": "#cf222e", "32;1": "#116329", "dim": "#59636e"},
}


def capture(command):
    """Run one shell command in a pseudo-terminal, so it prints in color, and return its output."""
    chunks = []

    def read(fd):
        chunks.append(os.read(fd, 65536))
        return chunks[-1]

    pty.spawn(["sh", "-c", command], read)
    output = b"".join(chunks).decode().replace("\r\n", "\n").replace("^D\b\b", "").rstrip("\n")
    return [f"$ {command}", *output.split("\n")]


def draw(lines, target, theme, scale=2.0, size=None):
    """Draw at double size. With `size`, put the text under the title on a canvas of exactly that size."""
    colors = THEMES[theme]
    regular, bold = (ImageFont.truetype(FONT, 14 * scale, index=i) for i in (0, 1))
    advance, line_height, margin = regular.getlength("M"), 21 * scale, 20 * scale
    plain = [re.sub(r"\x1b\[[\d;]*m", "", line) for line in lines]
    width = int(max(map(len, plain)) * advance + 2 * margin)
    height = int(len(lines) * line_height + 2 * margin)
    image = Image.new("RGB", size or (width, height), colors["back"])
    pen = ImageDraw.Draw(image)
    left, y = margin, margin
    if size:
        pen.text((60, 50), "partitionproof", font=ImageFont.truetype(FONT, 76, index=1), fill=colors["text"])
        subtitle = "Which partitioner wrote this Kafka topic?"
        pen.text((62, 150), subtitle, font=ImageFont.truetype(FONT, 34), fill=colors["dim"])
        left, y = 62, 235
    for line in lines:
        x, color = left, colors["text"]
        for part in re.split(r"(\x1b\[[\d;]*m)", line):
            if part.startswith("\x1b"):
                color = colors.get(part[2:-1], colors["text"])
            elif part:
                pen.text((x, y), part, font=bold if line.startswith("$ ") else regular, fill=color)
                x += len(part) * advance
        assert not size or (x <= size[0] - 40 and y + line_height <= size[1]), line
        y += line_height
    image.save(target, optimize=True)


if __name__ == "__main__":
    os.chdir(ROOT / "examples")
    IMAGES.mkdir(parents=True, exist_ok=True)
    shots = {
        "mixed": capture("partitionproof orders.txt --partitions 12 --show 3"),
        "plan": capture("partitionproof payments.txt --partitions 12 --plan 24"),
    }
    for name, lines in shots.items():
        for theme in THEMES:
            draw(lines, IMAGES / f"{name}-{theme}.png", theme)
    # The social preview has room for the first lines only: the command, the verdict and both names.
    draw(shots["mixed"][:15], IMAGES / "social-preview.png", "dark", scale=1.2, size=(1280, 640))
