"""Assemble docs/images/.frames/*.png (from `npm run media`) into docs/images/failover.gif. Needs Pillow (dev only)."""
import sys
from pathlib import Path

from PIL import Image

ROOT = Path(__file__).resolve().parent.parent
FRAMES = ROOT / "docs/images/.frames"
OUT = ROOT / "docs/images/failover.gif"
WIDTH = 960


def main() -> int:
    paths = sorted(FRAMES.glob("*.png"))
    if not paths:
        print(f"No frames in {FRAMES}; run `npm run media` in frontend/ first.")
        return 1
    frames = []
    for p in paths:
        im = Image.open(p).convert("RGB")
        im = im.resize((WIDTH, round(im.height * WIDTH / im.width)), Image.LANCZOS)
        frames.append(im.quantize(colors=128, method=Image.Quantize.MEDIANCUT, dither=Image.Dither.NONE))
    durations = [450] * len(frames)
    durations[-1] = 2200  # hold the recovered state before looping
    frames[0].save(OUT, save_all=True, append_images=frames[1:], duration=durations, loop=0, optimize=True)
    print(f"{OUT} ({len(frames)} frames, {OUT.stat().st_size // 1024} KB)")
    return 0


if __name__ == "__main__":
    sys.exit(main())
