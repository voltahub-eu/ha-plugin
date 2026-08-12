"""One-off script to generate HA-brands/HACS-format PNG assets from the
official Voltahub logo source files. Not part of the integration runtime —
run manually whenever the source logos change.

Output spec (matches home-assistant/brands requirements):
- icon.png / icon@2x.png: square, transparent background, content trimmed
  and centered (256x256 / 512x512).
- logo.png / logo@2x.png: horizontal wordmark, transparent background,
  trimmed to content, height-capped (128px / 256px), width-capped (512px /
  1024px) preserving aspect ratio.
- dark_icon.png / dark_logo.png (+ @2x): same treatment using the white
  logo variant, for legibility on dark backgrounds.
"""
from __future__ import annotations

import sys
from pathlib import Path

from PIL import Image

SRC_DIR = Path(r"C:\Users\PC\Downloads\Final Files")
ICON_SRC = SRC_DIR / "Logo Mark" / "PNG" / "Logomark 1.png"
ICON_DARK_SRC = SRC_DIR / "Logo Mark" / "PNG" / "Logomark White.png"
LOGO_SRC = SRC_DIR / "Primary Logo" / "PNG" / "Primary Logo 1.png"
LOGO_DARK_SRC = SRC_DIR / "Primary Logo" / "PNG" / "Primary Logo White.png"


def _trim(im: Image.Image) -> Image.Image:
    """Crop to the smallest bounding box that contains non-transparent pixels."""
    bbox = im.getbbox()
    return im.crop(bbox) if bbox else im


def _square_icon(src: Path, size: int) -> Image.Image:
    im = _trim(Image.open(src).convert("RGBA"))
    # Pad to square on the longer side, then resize to target — keeps the
    # mark centered instead of stretching it to fit a non-square canvas.
    side = max(im.size)
    canvas = Image.new("RGBA", (side, side), (0, 0, 0, 0))
    canvas.paste(im, ((side - im.width) // 2, (side - im.height) // 2), im)
    return canvas.resize((size, size), Image.LANCZOS)


def _logo(src: Path, max_height: int, max_width: int) -> Image.Image:
    im = _trim(Image.open(src).convert("RGBA"))
    scale = min(max_height / im.height, max_width / im.width)
    new_size = (round(im.width * scale), round(im.height * scale))
    return im.resize(new_size, Image.LANCZOS)


def generate(out_dir: Path) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)

    _square_icon(ICON_SRC, 256).save(out_dir / "icon.png")
    _square_icon(ICON_SRC, 512).save(out_dir / "icon@2x.png")
    _square_icon(ICON_DARK_SRC, 256).save(out_dir / "dark_icon.png")
    _square_icon(ICON_DARK_SRC, 512).save(out_dir / "dark_icon@2x.png")

    _logo(LOGO_SRC, 128, 512).save(out_dir / "logo.png")
    _logo(LOGO_SRC, 256, 1024).save(out_dir / "logo@2x.png")
    _logo(LOGO_DARK_SRC, 128, 512).save(out_dir / "dark_logo.png")
    _logo(LOGO_DARK_SRC, 256, 1024).save(out_dir / "dark_logo@2x.png")

    print(f"Generated brand assets in {out_dir}")


if __name__ == "__main__":
    if not ICON_SRC.exists():
        print(f"Source logo folder not found: {SRC_DIR}", file=sys.stderr)
        sys.exit(1)
    repo_root = Path(__file__).parent.parent
    # Both targets must stay in sync: the brand/ folder is what HA core
    # actually serves locally (see Integration.has_branding in HA's
    # loader.py), the brands-submission/ folder is the payload for a future
    # home-assistant/brands PR.
    generate(repo_root / "custom_components" / "voltahub" / "brand")
    generate(repo_root / "brands-submission" / "custom_integrations" / "voltahub")
