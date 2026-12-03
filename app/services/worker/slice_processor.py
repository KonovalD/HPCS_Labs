import math

from app.schemas.task import SliceResult
from constants import SLICE_LEVELS, SLICE_Q_HI, SLICE_Q_LO, SLICE_SIZE

LCG_MULTIPLIER = 1103515245
LCG_INCREMENT = 12345
LCG_MASK = 2**31 - 1
PIXEL_SHIFT = 19  # keeps the 12 high bits of the 31-bit state: 0..4095
PIXEL_MAX = SLICE_LEVELS - 1


class SliceProcessor:
    """Lab 4 processing step: synthetic slice from a seed, brightness window by histogram quantiles.

    Plain Python loops on purpose (the lab forbids NumPy/Numba): t_cpu must be interpreter time.
    """

    def __init__(self, size: int = SLICE_SIZE, q_lo: float = SLICE_Q_LO, q_hi: float = SLICE_Q_HI) -> None:
        self._size = size
        self._q_lo = q_lo
        self._q_hi = q_hi

    def build_slice(self, seed: int) -> list[int]:
        pixels = []
        x = seed
        for _ in range(self._size * self._size):
            x = (LCG_MULTIPLIER * x + LCG_INCREMENT) & LCG_MASK
            pixels.append(x >> PIXEL_SHIFT)

        return pixels

    def build_slice_result(self, seed: int) -> SliceResult:
        pixels = self.build_slice(seed)
        histogram = self.build_histogram(pixels)
        p_lo = self.get_quantile_level(histogram, self._q_lo, len(pixels))
        p_hi = self.get_quantile_level(histogram, self._q_hi, len(pixels))

        return self.build_window_stats(pixels, p_lo, p_hi)

    @staticmethod
    def build_histogram(pixels: list[int]) -> list[int]:
        histogram = [0] * SLICE_LEVELS
        for p in pixels:
            histogram[p] += 1

        return histogram

    @staticmethod
    def get_quantile_level(histogram: list[int], q: float, total: int) -> int:
        """Smallest level whose cumulative count reaches q of all pixels."""
        target = q * total
        cumulative = 0
        for level, count in enumerate(histogram):
            cumulative += count
            if cumulative >= target:
                return level

        return PIXEL_MAX

    @staticmethod
    def build_window_stats(pixels: list[int], p_lo: int, p_hi: int) -> SliceResult:
        width = p_hi - p_lo
        removed = 0
        kept = 0
        total = 0
        total_sq = 0
        for p in pixels:
            if p < p_lo or p > p_hi:
                removed += 1
                continue
            # Round half up (⌊x⌉); Python's round() would round halves to even. width == 0 maps the window to 0.
            value = (PIXEL_MAX * (p - p_lo) * 2 + width) // (2 * width) if width else 0
            kept += 1
            total += value
            total_sq += value * value

        mean = total / kept if kept else 0.0
        variance = total_sq / kept - mean * mean if kept else 0.0

        return SliceResult(p_lo=p_lo, p_hi=p_hi, removed=removed, mean=mean, std=math.sqrt(max(variance, 0.0)))
