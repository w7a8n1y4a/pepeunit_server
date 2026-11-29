import hashlib
import math
from collections.abc import Callable
from io import BytesIO
from typing import NamedTuple

from PIL import Image, ImageChops, ImageDraw, UnidentifiedImageError

from app.entities.shared.error_codes import ErrorCode
from app.use_cases.shared.errors import ValidationError
from app.use_cases.shared.validation.content_size import is_valid_content_size

Rgb = tuple[int, int, int]


class IconImage:
    """192x192 PNG. The same seed always draws the same bytes.

    Background is Perlin noise at several scales, each in its own
    Material color. A parametric fractal is painted on top as a seal,
    a frame closing on the center, or another abstract sign.
    """

    SIDE = 192
    PI = 3.141592653589793
    HALF_PI = 1.5707963267948966
    TAU = 6.283185307179586
    REACH = 0.66
    PALETTE: tuple[Rgb, ...] = (
        (244, 67, 54),
        (233, 30, 99),
        (156, 39, 176),
        (103, 58, 183),
        (63, 81, 181),
        (33, 150, 243),
        (3, 169, 244),
        (0, 188, 212),
        (0, 150, 136),
        (76, 175, 80),
        (139, 195, 74),
        (205, 220, 57),
        (255, 235, 59),
        (255, 193, 7),
        (255, 152, 0),
        (255, 87, 34),
    )
    SEAL = 0
    FRAME = 1
    STAR = 2
    KOCH = 3
    GASKET = 4
    RADIAL = 5
    KINDS = 6

    MAX_BYTES = 128 * 1024
    _SIGNATURE = b"\x89PNG\r\n\x1a\n"

    @classmethod
    def generate(cls, seed: str) -> bytes:
        digest = hashlib.sha256(seed.encode("utf-8")).digest()
        return cls.render(digest)

    @classmethod
    def md5(cls, image: bytes) -> str:
        return hashlib.md5(image, usedforsecurity=False).hexdigest()

    @classmethod
    def validate(cls, data: bytes) -> None:
        is_valid_content_size(
            data,
            cls.MAX_BYTES,
            code=ErrorCode.ICON_TOO_LARGE,
            message="Image is larger than 128KB",
        )
        cls.require_header(data)
        cls.require_decoded(data)

    @classmethod
    def require_header(cls, data: bytes) -> None:
        if (
            len(data) < 24
            or not data.startswith(cls._SIGNATURE)
            or int.from_bytes(data[8:12], "big") != 13
            or data[12:16] != b"IHDR"
        ):
            msg = "Image is not a PNG"
            raise ValidationError(msg, code=ErrorCode.ICON_NOT_PNG)
        width = int.from_bytes(data[16:20], "big")
        height = int.from_bytes(data[20:24], "big")
        if (width, height) != (cls.SIDE, cls.SIDE):
            msg = "Image must be 192x192 px"
            raise ValidationError(msg, code=ErrorCode.ICON_WRONG_SIZE)

    @classmethod
    def require_decoded(cls, data: bytes) -> None:
        try:
            with Image.open(BytesIO(data)) as image:
                image.load()
                if image.format != "PNG" or getattr(image, "n_frames", 1) != 1:
                    msg = "Image is not a PNG"
                    raise ValidationError(msg, code=ErrorCode.ICON_NOT_PNG)
                if image.size != (cls.SIDE, cls.SIDE):
                    msg = "Image must be 192x192 px"
                    raise ValidationError(msg, code=ErrorCode.ICON_WRONG_SIZE)
        except ValidationError:
            raise
        except (
            UnidentifiedImageError,
            Image.DecompressionBombError,
            OSError,
            ValueError,
            SyntaxError,
        ) as err:
            msg = "Image is not a PNG"
            raise ValidationError(msg, code=ErrorCode.ICON_NOT_PNG) from err

    @classmethod
    def render(cls, digest: bytes) -> bytes:
        ink = Ink(digest)
        noise = Noise(ink)
        field = IconImage.build_field(ink)
        image = Image.new("RGB", (cls.SIDE, cls.SIDE), field.base)
        IconImage.paint_field(image, noise, field)
        IconImage.paint_mark(image, ink, field.colors)
        buffer = BytesIO()
        image.save(buffer, format="PNG", compress_level=9)
        return buffer.getvalue()

    @staticmethod
    def sin(angle: float) -> float:
        x = angle - math.floor(angle / IconImage.TAU + 0.5) * IconImage.TAU
        if x > IconImage.HALF_PI:
            x = IconImage.PI - x
        elif x < -IconImage.HALF_PI:
            x = -IconImage.PI - x
        x2 = x * x
        return x * (
            1.0
            + x2
            * (
                -1.0 / 6.0
                + x2
                * (
                    1.0 / 120.0
                    + x2
                    * (
                        -1.0 / 5040.0
                        + x2
                        * (
                            1.0 / 362880.0
                            + x2
                            * (-1.0 / 39916800.0 + x2 * (1.0 / 6227020800.0))
                        )
                    )
                )
            )
        )

    @staticmethod
    def cos(angle: float) -> float:
        return IconImage.sin(angle + IconImage.HALF_PI)

    @staticmethod
    def rint(value: float) -> int:
        if value >= 0.0:
            return math.floor(value + 0.5)
        return -math.floor(-value + 0.5)

    @staticmethod
    def byte(value: float) -> int:
        rounded = IconImage.rint(value)
        if rounded < 0:
            return 0
        if rounded > 255:
            return 255
        return rounded

    @staticmethod
    def smooth(edge0: float, edge1: float, value: float) -> float:
        span = edge1 - edge0
        if span <= 0.0:
            return 1.0 if value >= edge0 else 0.0
        t = (value - edge0) / span
        if t <= 0.0:
            return 0.0
        if t >= 1.0:
            return 1.0
        return t * t * (3.0 - 2.0 * t)

    @staticmethod
    def luma(color: Rgb) -> int:
        return (color[0] * 3 + color[1] * 6 + color[2]) // 10

    @staticmethod
    def apart(left: Rgb, right: Rgb) -> int:
        return (
            abs(left[0] - right[0])
            + abs(left[1] - right[1])
            + abs(left[2] - right[2])
            + abs(IconImage.luma(left) - IconImage.luma(right))
        )

    @staticmethod
    def farthest(blocked: tuple[Rgb, ...]) -> Rgb:
        best = IconImage.PALETTE[0]
        score = -1
        for color in IconImage.PALETTE:
            dist = min(IconImage.apart(color, other) for other in blocked)
            if dist > score:
                best = color
                score = dist
        return best

    @staticmethod
    def turns(ink: Ink) -> float:
        return ink.span(0, 359) * IconImage.TAU / 360.0

    @staticmethod
    def build_field(ink: Ink) -> Field:
        start = ink.below(len(IconImage.PALETTE))
        step = 1 if ink.bit() else 2
        colors = tuple(
            IconImage.PALETTE[(start + index * step) % len(IconImage.PALETTE)]
            for index in range(4)
        )
        coarse = ink.span(11, 20) / 1000.0
        return Field(colors[0], IconImage.octaves(ink, colors, coarse), colors)

    @staticmethod
    def octaves(
        ink: Ink, colors: tuple[Rgb, ...], coarse: float
    ) -> tuple[Octave, ...]:
        mid = coarse * ink.span(24, 38) / 10.0
        fine = coarse * ink.span(52, 84) / 10.0
        return (
            IconImage.octave(ink, colors[1], coarse, 0.22, 0.58, 1.0),
            IconImage.octave(ink, colors[2], mid, 0.46, 0.70, 1.0),
            IconImage.octave(
                ink, colors[3], fine, 0.58, 0.78, ink.span(40, 64) / 100.0
            ),
        )

    @staticmethod
    def octave(
        ink: Ink,
        color: Rgb,
        freq: float,
        lo: float,
        hi: float,
        gain: float,
    ) -> Octave:
        shift = ink.span(-5, 5) / 100.0
        return Octave(
            color,
            freq,
            ink.span(0, 5000) / 10.0,
            ink.span(0, 5000) / 10.0,
            lo + shift,
            hi + shift,
            gain,
        )

    @staticmethod
    def paint_field(image: Image.Image, noise: Noise, field: Field) -> None:

        image.frombytes(IconImage.field_bytes(noise, field))

    @staticmethod
    def field_bytes(noise: Noise, field: Field) -> bytes:
        cells = IconImage.SIDE // 2 + 1
        samples = IconImage.lattice(noise, field, cells)
        return bytes(IconImage.expand(samples, cells))

    @staticmethod
    def lattice(noise: Noise, field: Field, cells: int) -> list[Rgb]:
        samples: list[Rgb] = []
        push = samples.append
        at = noise.at
        octaves = field.octaves
        base = field.base
        for gy in range(cells):
            py = float(gy * 2)
            for gx in range(cells):
                push(IconImage.mix(at, octaves, base, float(gx * 2), py))
        return samples

    @staticmethod
    def mix(
        at: Callable[[float, float], float],
        octaves: tuple[Octave, ...],
        base: Rgb,
        x: float,
        y: float,
    ) -> Rgb:
        red, green, blue = float(base[0]), float(base[1]), float(base[2])
        for octave in octaves:
            weight = IconImage.amp(at, octave, x, y)
            red += (octave.color[0] - red) * weight
            green += (octave.color[1] - green) * weight
            blue += (octave.color[2] - blue) * weight
        return IconImage.byte(red), IconImage.byte(green), IconImage.byte(blue)

    @staticmethod
    def amp(
        at: Callable[[float, float], float],
        octave: Octave,
        x: float,
        y: float,
    ) -> float:
        unit = (
            at(x * octave.freq + octave.ox, y * octave.freq + octave.oy) + 0.65
        ) / 1.3
        if unit < 0.0:
            unit = 0.0
        elif unit > 1.0:
            unit = 1.0
        return IconImage.smooth(octave.lo, octave.hi, unit) * octave.gain

    @staticmethod
    def expand(samples: list[Rgb], cells: int) -> bytearray:
        span = IconImage.SIDE * 3
        raw = bytearray(span * IconImage.SIDE)
        tiles = cells - 1
        for gy in range(tiles):
            even, odd = IconImage.expand_row(samples, cells, gy)
            start = gy * 2 * span
            raw[start : start + span] = even
            raw[start + span : start + 2 * span] = odd
        return raw

    @staticmethod
    def expand_row(
        samples: list[Rgb], cells: int, gy: int
    ) -> tuple[bytearray, bytearray]:
        span = IconImage.SIDE * 3
        even = bytearray(span)
        odd = bytearray(span)
        row0 = gy * cells
        row1 = row0 + cells
        cursor = 0
        for gx in range(cells - 1):
            c00 = samples[row0 + gx]
            c10 = samples[row0 + gx + 1]
            c01 = samples[row1 + gx]
            c11 = samples[row1 + gx + 1]
            IconImage.store(even, cursor, c00)
            IconImage.store(even, cursor + 3, IconImage.avg(c00, c10))
            left = IconImage.avg(c00, c01)
            IconImage.store(odd, cursor, left)
            IconImage.store(
                odd, cursor + 3, IconImage.avg(left, IconImage.avg(c10, c11))
            )
            cursor += 6
        return even, odd

    @staticmethod
    def store(buf: bytearray, cursor: int, color: Rgb) -> None:
        buf[cursor] = color[0]
        buf[cursor + 1] = color[1]
        buf[cursor + 2] = color[2]

    @staticmethod
    def avg(left: Rgb, right: Rgb) -> Rgb:
        return (
            (left[0] + right[0]) // 2,
            (left[1] + right[1]) // 2,
            (left[2] + right[2]) // 2,
        )

    @staticmethod
    def mask() -> Image.Image:
        return Image.new("L", (IconImage.SIDE, IconImage.SIDE), 0)

    @staticmethod
    def paint_mark(
        image: Image.Image, ink: Ink, colors: tuple[Rgb, ...]
    ) -> None:
        place = IconImage.place(ink)
        outer = IconImage.spec(ink, ink.below(IconImage.KINDS), place.radius)
        front = IconImage.draw(
            IconImage.mask(),
            place.cx,
            place.cy,
            place.radius,
            place.angle,
            outer,
        )
        back = IconImage.inset(ink, place, outer)
        primary = IconImage.farthest(colors)
        IconImage.blit(
            image, front, primary, back, IconImage.farthest((*colors, primary))
        )

    @staticmethod
    def place(ink: Ink) -> Place:
        angle = IconImage.turns(ink)
        roll = ink.u8()
        if roll < 150:
            return IconImage.emblem(ink, angle)
        if roll < 215:
            return Place(
                IconImage.SIDE / 2,
                IconImage.SIDE / 2,
                float(ink.span(92, 112)),
                angle,
            )
        return IconImage.corner(ink, angle)

    @staticmethod
    def corner(ink: Ink, angle: float) -> Place:
        """A whole sign sitting in part of the field, noise around it."""
        radius = float(ink.span(48, 68))
        margin = int(radius) + 6
        return Place(
            float(ink.span(margin, IconImage.SIDE - margin)),
            float(ink.span(margin, IconImage.SIDE - margin)),
            radius,
            angle,
        )

    @staticmethod
    def emblem(ink: Ink, angle: float) -> Place:
        radius = float(ink.span(64, 84))
        slack = min(16, int(90 - radius))
        return Place(
            IconImage.SIDE / 2 + ink.span(-slack, slack),
            IconImage.SIDE / 2 + ink.span(-slack, slack),
            radius,
            angle,
        )

    @staticmethod
    def inset(ink: Ink, place: Place, outer: Form) -> Image.Image:
        hole = IconImage.opening(outer, place.radius)
        if hole < 18.0:
            return IconImage.mask()
        inner = IconImage.spec(ink, ink.below(IconImage.KINDS), hole)
        return IconImage.draw(
            IconImage.mask(),
            place.cx,
            place.cy,
            hole,
            place.angle + IconImage.turns(ink),
            inner,
        )

    @staticmethod
    def blit(
        image: Image.Image,
        front: Image.Image,
        primary: Rgb,
        back: Image.Image,
        secondary: Rgb,
    ) -> None:
        image.paste(
            Image.new("RGB", (IconImage.SIDE, IconImage.SIDE), primary),
            mask=front,
        )
        image.paste(
            Image.new("RGB", (IconImage.SIDE, IconImage.SIDE), secondary),
            mask=back,
        )

    @staticmethod
    def form(
        kind: int,
        sides: int = 4,
        count: int = 1,
        band: float = 0.16,
        gap: float = 0.1,
        aspect: float = 1.0,
        twist: float = 0.0,
        ticks: int = 0,
        tall: bool = False,
        points: int = 5,
        inner: float = 0.4,
        depth: int = 1,
        bulge: float = 0.86,
        arms: int = 5,
        end_sides: int = 4,
        hollow: bool = False,
    ) -> Form:
        return Form(
            kind,
            sides,
            count,
            band,
            gap,
            aspect,
            twist,
            ticks,
            tall,
            points,
            inner,
            depth,
            bulge,
            arms,
            end_sides,
            hollow,
        )

    @staticmethod
    def spec(ink: Ink, kind: int, radius: float) -> Form:
        if kind == IconImage.SEAL:
            return IconImage.seal_spec(ink)
        if kind == IconImage.FRAME:
            return IconImage.frame_spec(ink)
        if kind == IconImage.STAR:
            return IconImage.star_spec(ink)
        if kind == IconImage.KOCH:
            return IconImage.koch_spec(ink, radius)
        if kind == IconImage.GASKET:
            return IconImage.gasket_spec(ink, radius)
        return IconImage.radial_spec(ink, radius)

    @staticmethod
    def seal_spec(ink: Ink) -> Form:
        sides = ink.span(12, 18) if ink.u8() < 120 else ink.span(5, 8)
        ticks = ink.span(5, 9) * 2 if ink.bit() else 0
        return IconImage.form(
            IconImage.SEAL,
            sides=sides,
            count=ink.span(2, 3),
            band=ink.span(15, 24) / 100.0,
            gap=ink.span(7, 13) / 100.0,
            aspect=ink.span(100, 124) / 100.0,
            twist=ink.span(0, 22) * IconImage.TAU / 360.0,
            ticks=ticks,
            tall=ink.bit(),
        )

    @staticmethod
    def frame_spec(ink: Ink) -> Form:
        roll = ink.u8()
        if roll < 150:
            sides = 4
        elif roll < 210:
            sides = 3
        else:
            sides = ink.span(5, 6)
        twist = (
            0.0 if ink.u8() < 110 else ink.span(7, 16) * IconImage.TAU / 360.0
        )
        return IconImage.form(
            IconImage.FRAME,
            sides=sides,
            count=ink.span(4, 6),
            band=ink.span(12, 18) / 100.0,
            gap=ink.span(6, 11) / 100.0,
            aspect=ink.span(108, 150) / 100.0,
            twist=twist,
            tall=ink.bit(),
        )

    @staticmethod
    def star_spec(ink: Ink) -> Form:
        return IconImage.form(
            IconImage.STAR,
            points=ink.span(4, 8),
            inner=ink.span(32, 46) / 100.0,
            hollow=ink.u8() < 80,
        )

    @staticmethod
    def koch_spec(ink: Ink, radius: float) -> Form:
        bulge = ink.span(-100, 120) / 100.0
        if -0.4 < bulge < 0.4:
            bulge = 0.86 if bulge >= 0.0 else -0.72
        if radius < 40.0:
            depth = 1
        elif radius < 96.0:
            depth = 2
        else:
            depth = ink.span(2, 3)
        return IconImage.form(
            IconImage.KOCH,
            sides=ink.span(3, 6),
            depth=depth,
            bulge=bulge,
            hollow=bulge > 0.0 and ink.u8() < 70,
            aspect=ink.span(100, 118) / 100.0,
            tall=ink.bit(),
        )

    @staticmethod
    def gasket_spec(ink: Ink, radius: float) -> Form:
        if radius < 42.0 or not ink.bit():
            depth = 1
        elif radius > 90.0 and ink.bit():
            depth = 3
        else:
            depth = 2
        return IconImage.form(
            IconImage.GASKET,
            sides=ink.span(3, 5),
            depth=depth,
            twist=ink.span(0, 18) * IconImage.TAU / 360.0,
            hollow=ink.bit(),
        )

    @staticmethod
    def radial_spec(ink: Ink, radius: float) -> Form:
        arms = ink.span(3, 6)
        depth = 2 if radius > 100.0 and arms <= 4 and ink.bit() else 1
        return IconImage.form(
            IconImage.RADIAL,
            arms=arms,
            end_sides=ink.span(3, 6),
            depth=depth,
            twist=ink.span(-18, 18) * IconImage.TAU / 360.0,
            band=ink.span(7, 12) / 100.0,
        )

    @staticmethod
    def draw(
        mask: Image.Image,
        cx: float,
        cy: float,
        radius: float,
        angle: float,
        form: Form,
    ) -> Image.Image:
        if form.kind in {IconImage.SEAL, IconImage.FRAME}:
            return IconImage.draw_concentric(mask, cx, cy, radius, angle, form)
        if form.kind == IconImage.STAR:
            return IconImage.draw_star(mask, cx, cy, radius, angle, form)
        if form.kind == IconImage.KOCH:
            return IconImage.draw_koch(mask, cx, cy, radius, angle, form)
        if form.kind == IconImage.GASKET:
            return IconImage.gasket_at(
                mask, cx, cy, radius, angle, form, form.depth
            )
        return IconImage.radial_node(
            mask, cx, cy, radius, angle, form, form.depth, True
        )

    @staticmethod
    def opening(form: Form, radius: float) -> float:
        if form.kind in {IconImage.SEAL, IconImage.FRAME}:
            return IconImage.concentric_hole(form, radius) / form.aspect * 0.84
        if form.kind == IconImage.STAR:
            return radius * form.inner * 0.78
        if form.kind == IconImage.KOCH:
            scale = 0.50 if form.hollow else 0.44
            return radius * scale
        if form.kind == IconImage.GASKET:
            return radius * 0.22
        return radius * 0.26

    @staticmethod
    def band_shrink(form: Form, radius: float) -> tuple[float, float]:
        band = form.band
        floor = 5.5 / radius if radius > 0.0 else band
        band = min(max(band, floor), 0.4)
        shrink = max(1.0 - band - form.gap, 0.5)
        return band, shrink

    @staticmethod
    def concentric_hole(form: Form, radius: float) -> float:
        band, shrink = IconImage.band_shrink(form, radius)
        ring = radius
        hole = ring * (1.0 - band)
        for _ in range(form.count):
            if ring < 12.0:
                break
            hole = ring * (1.0 - band)
            ring *= shrink
        return hole

    @staticmethod
    def draw_concentric(
        mask: Image.Image,
        cx: float,
        cy: float,
        radius: float,
        angle: float,
        form: Form,
    ) -> Image.Image:
        band, shrink = IconImage.band_shrink(form, radius)
        ring = radius
        for index in range(form.count):
            if ring < 12.0:
                break
            ang = angle + form.twist * index
            mask = IconImage.cut(
                mask,
                IconImage.ngon(cx, cy, ring, form, ang),
                IconImage.ngon(cx, cy, ring * (1.0 - band), form, ang),
            )
            ring *= shrink
        if form.ticks:
            mask = IconImage.ticks(mask, cx, cy, radius, angle, form.ticks)
        return mask

    @staticmethod
    def draw_star(
        mask: Image.Image,
        cx: float,
        cy: float,
        radius: float,
        angle: float,
        form: Form,
    ) -> Image.Image:
        outer = IconImage.star(cx, cy, radius, angle, form.points, form.inner)
        if not form.hollow:
            return IconImage.fill(mask, outer)
        inner = IconImage.star(
            cx, cy, radius * 0.62, angle, form.points, form.inner
        )
        return IconImage.cut(mask, outer, inner)

    @staticmethod
    def draw_koch(
        mask: Image.Image,
        cx: float,
        cy: float,
        radius: float,
        angle: float,
        form: Form,
    ) -> Image.Image:
        rx, ry = IconImage.axes(radius, form.aspect, form.tall)
        outer = IconImage.koch(
            cx, cy, rx, ry, angle, form.sides, form.depth, form.bulge
        )
        if not form.hollow:
            return IconImage.fill(mask, outer)
        inner = IconImage.koch(
            cx,
            cy,
            rx * 0.58,
            ry * 0.58,
            angle,
            form.sides,
            form.depth,
            form.bulge,
        )
        return IconImage.cut(mask, outer, inner)

    @staticmethod
    def gasket_at(
        mask: Image.Image,
        cx: float,
        cy: float,
        radius: float,
        angle: float,
        form: Form,
        level: int,
    ) -> Image.Image:
        if level <= 0 or radius < 8.0:
            return IconImage.gasket_leaf(mask, cx, cy, radius, angle, form)
        step = IconImage.TAU / form.sides
        for index in range(form.sides):
            arm = angle + step * index
            mask = IconImage.gasket_at(
                mask,
                cx + IconImage.cos(arm) * radius * 0.5,
                cy + IconImage.sin(arm) * radius * 0.5,
                radius * 0.5,
                angle + form.twist,
                form,
                level - 1,
            )
        return mask

    @staticmethod
    def gasket_leaf(
        mask: Image.Image,
        cx: float,
        cy: float,
        radius: float,
        angle: float,
        form: Form,
    ) -> Image.Image:
        outer = IconImage.ngon_r(cx, cy, radius, angle, form.sides)
        if form.hollow and radius >= 12.0:
            inner = IconImage.ngon_r(cx, cy, radius * 0.52, angle, form.sides)
            return IconImage.cut(mask, outer, inner)
        return IconImage.fill(mask, outer)

    @staticmethod
    def radial_node(
        mask: Image.Image,
        cx: float,
        cy: float,
        radius: float,
        angle: float,
        form: Form,
        level: int,
        root: bool,
    ) -> Image.Image:
        if not root:
            mask = IconImage.fill(
                mask,
                IconImage.ngon_r(
                    cx,
                    cy,
                    max(6.0, radius * 0.34),
                    angle,
                    form.end_sides,
                ),
            )
        if root:
            mask = IconImage.spokes(mask, cx, cy, radius, angle, form)
        if level <= 0 or radius < 22.0:
            return mask
        return IconImage.radial_arms(mask, cx, cy, radius, angle, form, level)

    @staticmethod
    def spokes(
        mask: Image.Image,
        cx: float,
        cy: float,
        radius: float,
        angle: float,
        form: Form,
    ) -> Image.Image:
        width = max(4.0, radius * form.band)
        step = IconImage.TAU / form.arms
        for index in range(form.arms):
            mask = IconImage.fill(
                mask,
                IconImage.bar(
                    cx,
                    cy,
                    angle + step * index,
                    radius * 0.30,
                    radius * IconImage.REACH,
                    width,
                ),
            )
        return mask

    @staticmethod
    def radial_arms(
        mask: Image.Image,
        cx: float,
        cy: float,
        radius: float,
        angle: float,
        form: Form,
        level: int,
    ) -> Image.Image:
        step = IconImage.TAU / form.arms
        dist = radius * IconImage.REACH
        child = radius * 0.42
        for index in range(form.arms):
            arm = angle + step * index + form.twist
            mask = IconImage.radial_node(
                mask,
                cx + IconImage.cos(arm) * dist,
                cy + IconImage.sin(arm) * dist,
                child,
                arm,
                form,
                level - 1,
                False,
            )
        return mask

    @staticmethod
    def axes(radius: float, aspect: float, tall: bool) -> tuple[float, float]:
        minor = radius / aspect
        if tall:
            return minor, radius
        return radius, minor

    @staticmethod
    def vertices(
        cx: float,
        cy: float,
        rx: float,
        ry: float,
        angle: float,
        sides: int,
    ) -> list[tuple[float, float]]:
        step = IconImage.TAU / sides
        return [
            (
                cx + rx * IconImage.cos(angle + step * i),
                cy + ry * IconImage.sin(angle + step * i),
            )
            for i in range(sides)
        ]

    @staticmethod
    def ngon(
        cx: float, cy: float, radius: float, form: Form, angle: float
    ) -> list[tuple[int, int]]:
        rx, ry = IconImage.axes(radius, form.aspect, form.tall)
        return IconImage.ints(
            IconImage.vertices(cx, cy, rx, ry, angle, form.sides)
        )

    @staticmethod
    def ngon_r(
        cx: float, cy: float, radius: float, angle: float, sides: int
    ) -> list[tuple[int, int]]:
        return IconImage.ints(
            IconImage.vertices(cx, cy, radius, radius, angle, sides)
        )

    @staticmethod
    def star(
        cx: float,
        cy: float,
        radius: float,
        angle: float,
        points: int,
        inner: float,
    ) -> list[tuple[int, int]]:
        step = IconImage.PI / points
        pts: list[tuple[int, int]] = []
        for index in range(points * 2):
            reach = radius if index % 2 == 0 else radius * inner
            arm = angle + step * index
            pts.append(
                (
                    IconImage.rint(cx + reach * IconImage.cos(arm)),
                    IconImage.rint(cy + reach * IconImage.sin(arm)),
                )
            )
        return pts

    @staticmethod
    def koch(
        cx: float,
        cy: float,
        rx: float,
        ry: float,
        angle: float,
        sides: int,
        depth: int,
        bulge: float,
    ) -> list[tuple[int, int]]:
        raw = IconImage.vertices(cx, cy, rx, ry, angle, sides)
        acc: list[tuple[float, float]] = []
        count = len(raw)
        for index in range(count):
            ax, ay = raw[index]
            bx, by = raw[(index + 1) % count]
            acc.extend(IconImage.koch_edge(ax, ay, bx, by, depth, bulge))
        return IconImage.ints(acc)

    @staticmethod
    def koch_edge(
        ax: float, ay: float, bx: float, by: float, depth: int, bulge: float
    ) -> list[tuple[float, float]]:
        if depth <= 0:
            return [(ax, ay)]
        dx = bx - ax
        dy = by - ay
        p1 = (ax + dx / 3.0, ay + dy / 3.0)
        p2 = (ax + 2.0 * dx / 3.0, ay + 2.0 * dy / 3.0)
        peak = (
            (p1[0] + p2[0]) / 2.0 + (-dy) * bulge / 3.0,
            (p1[1] + p2[1]) / 2.0 + dx * bulge / 3.0,
        )
        return [
            *IconImage.koch_edge(ax, ay, p1[0], p1[1], depth - 1, bulge),
            *IconImage.koch_edge(
                p1[0], p1[1], peak[0], peak[1], depth - 1, bulge
            ),
            *IconImage.koch_edge(
                peak[0], peak[1], p2[0], p2[1], depth - 1, bulge
            ),
            *IconImage.koch_edge(p2[0], p2[1], bx, by, depth - 1, bulge),
        ]

    @staticmethod
    def bar(
        cx: float,
        cy: float,
        angle: float,
        r0: float,
        r1: float,
        width: float,
    ) -> list[tuple[int, int]]:
        c = IconImage.cos(angle)
        s = IconImage.sin(angle)
        nx = -s * width / 2.0
        ny = c * width / 2.0
        x0 = cx + c * r0
        y0 = cy + s * r0
        x1 = cx + c * r1
        y1 = cy + s * r1
        return [
            (IconImage.rint(x0 + nx), IconImage.rint(y0 + ny)),
            (IconImage.rint(x1 + nx), IconImage.rint(y1 + ny)),
            (IconImage.rint(x1 - nx), IconImage.rint(y1 - ny)),
            (IconImage.rint(x0 - nx), IconImage.rint(y0 - ny)),
        ]

    @staticmethod
    def ticks(
        mask: Image.Image,
        cx: float,
        cy: float,
        radius: float,
        angle: float,
        count: int,
    ) -> Image.Image:
        length = max(7.0, radius * 0.13)
        width = max(4.0, length * 0.42)
        step = IconImage.TAU / count
        for index in range(count):
            mask = IconImage.fill(
                mask,
                IconImage.bar(
                    cx,
                    cy,
                    angle + step * index,
                    radius * 0.90,
                    radius + length,
                    width,
                ),
            )
        return mask

    @staticmethod
    def ints(raw: list[tuple[float, float]]) -> list[tuple[int, int]]:
        return [(IconImage.rint(x), IconImage.rint(y)) for x, y in raw]

    @staticmethod
    def fill(mask: Image.Image, pts: list[tuple[int, int]]) -> Image.Image:
        if len(pts) >= 3:
            ImageDraw.Draw(mask).polygon(pts, fill=255)
        return mask

    @staticmethod
    def cut(
        mask: Image.Image,
        outer: list[tuple[int, int]],
        inner: list[tuple[int, int]],
    ) -> Image.Image:
        if len(outer) < 3:
            return mask
        band = Image.new("L", (IconImage.SIDE, IconImage.SIDE), 0)
        pen = ImageDraw.Draw(band)
        pen.polygon(outer, fill=255)
        if len(inner) >= 3:
            pen.polygon(inner, fill=0)
        return ImageChops.lighter(mask, band)


class Ink:
    """Integer stream. The same digest always yields the same numbers."""

    MASK64 = (1 << 64) - 1

    def __init__(self, digest: bytes) -> None:
        state = 0
        for byte in digest:
            state = (state * 131 + byte) & Ink.MASK64
        self._state = state or 1

    def step(self) -> int:
        self._state = (
            self._state * 6364136223846793005 + 1442695040888963407
        ) & Ink.MASK64
        return self._state

    def u8(self) -> int:
        return (self.step() >> 33) & 255

    def below(self, limit: int) -> int:
        if limit <= 1:
            return 0
        return (self.step() >> 17) % limit

    def span(self, low: int, high: int) -> int:
        return low + self.below(high - low + 1)

    def bit(self) -> bool:
        return bool(self.u8() & 1)


class Noise:
    """2D Perlin. Only + and *, so two hosts sample the same field."""

    GRADS = (
        (1.0, 1.0),
        (-1.0, 1.0),
        (1.0, -1.0),
        (-1.0, -1.0),
        (1.0, 0.0),
        (-1.0, 0.0),
        (0.0, 1.0),
        (0.0, -1.0),
    )

    def __init__(self, ink: Ink) -> None:
        perm = list(range(256))
        for index in range(255, 0, -1):
            swap = ink.below(index + 1)
            perm[index], perm[swap] = perm[swap], perm[index]
        self._p = [*perm, *perm]

    def at(self, x: float, y: float) -> float:
        x0 = math.floor(x)
        y0 = math.floor(y)
        xf = x - x0
        yf = y - y0
        xi = int(x0) & 255
        yi = int(y0) & 255
        u = Noise.fade(xf)
        v = Noise.fade(yf)
        p = self._p
        aa = p[p[xi] + yi]
        ab = p[p[xi] + yi + 1]
        ba = p[p[xi + 1] + yi]
        bb = p[p[xi + 1] + yi + 1]
        top = Noise.lerp(
            Noise.grad(aa, xf, yf), Noise.grad(ba, xf - 1.0, yf), u
        )
        bot = Noise.lerp(
            Noise.grad(ab, xf, yf - 1.0),
            Noise.grad(bb, xf - 1.0, yf - 1.0),
            u,
        )
        return Noise.lerp(top, bot, v)

    @staticmethod
    def fade(t: float) -> float:
        return t * t * t * (t * (t * 6.0 - 15.0) + 10.0)

    @staticmethod
    def lerp(a: float, b: float, t: float) -> float:
        return a + t * (b - a)

    @staticmethod
    def grad(h: int, x: float, y: float) -> float:
        gx, gy = Noise.GRADS[h & 7]
        return gx * x + gy * y


class Octave(NamedTuple):
    color: Rgb
    freq: float
    ox: float
    oy: float
    lo: float
    hi: float
    gain: float


class Field(NamedTuple):
    base: Rgb
    octaves: tuple[Octave, ...]
    colors: tuple[Rgb, ...]


class Place(NamedTuple):
    cx: float
    cy: float
    radius: float
    angle: float


class Form(NamedTuple):
    kind: int
    sides: int
    count: int
    band: float
    gap: float
    aspect: float
    twist: float
    ticks: int
    tall: bool
    points: int
    inner: float
    depth: int
    bulge: float
    arms: int
    end_sides: int
    hollow: bool
