"""Deterministic PRNG engine with snapshotable state and chaos distributions."""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any, Dict, List, Sequence, Tuple, TypeVar

T = TypeVar("T")

MASK_64 = (1 << 64) - 1
MASK_32 = (1 << 32) - 1


def _rotl(x: int, k: int) -> int:
    """Rotate a 64-bit unsigned integer left by k bits."""
    return ((x << k) | (x >> (64 - k))) & MASK_64


@dataclass(frozen=True)
class RNGSnapshot:
    """Serializable snapshot of DeterministicRNG internal state."""

    seed: int
    s0: int
    s1: int
    draws: int


class DeterministicRNG:
    """Xoroshiro128++ deterministic PRNG with O(1) snapshot and rewind."""

    def __init__(self, seed: int = 42) -> None:
        """Initialize the PRNG from an integer seed using SplitMix64 seeding."""
        self.seed = int(seed)
        self._s0, self._s1 = self._splitmix_pair(self.seed)
        self.draws = 0

    @staticmethod
    def _splitmix64(state: int) -> Tuple[int, int]:
        """Advance a 64-bit SplitMix64 state and return (new_state, value)."""
        state = (state + 0x9E3779B97F4A7C15) & MASK_64
        z = state
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK_64
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK_64
        return state, (z ^ (z >> 31)) & MASK_64

    @classmethod
    def _splitmix_pair(cls, seed: int) -> Tuple[int, int]:
        """Derive a non-zero 128-bit Xoroshiro128++ seed pair."""
        st, s0 = cls._splitmix64(seed & MASK_64)
        st, s1 = cls._splitmix64(st)
        if s0 == 0 and s1 == 0:
            s0 = 0x9E3779B97F4A7C15
            s1 = 0xBF58476D1CE4E5B9
        return s0, s1

    def snapshot(self) -> RNGSnapshot:
        """Capture exact PRNG state for time-travel rewind."""
        return RNGSnapshot(seed=self.seed, s0=self._s0, s1=self._s1, draws=self.draws)

    def restore(self, snap: RNGSnapshot) -> None:
        """Restore exact PRNG state from an RNGSnapshot."""
        self.seed = snap.seed
        self._s0 = snap.s0
        self._s1 = snap.s1
        self.draws = snap.draws

    def fork(self, tag: str) -> "DeterministicRNG":
        """Derive an independent deterministic child PRNG from a string tag."""
        acc = self.next_u64()
        for ch in tag.encode("utf-8"):
            acc = ((acc * 1099511628211) ^ ch) & MASK_64
        return DeterministicRNG(acc)

    def next_u64(self) -> int:
        """Return the next uniform 64-bit unsigned integer."""
        s0 = self._s0
        s1 = self._s1
        result = (_rotl((s0 + s1) & MASK_64, 17) + s0) & MASK_64
        s1 ^= s0
        self._s0 = (_rotl(s0, 49) ^ s1 ^ ((s1 << 21) & MASK_64)) & MASK_64
        self._s1 = _rotl(s1, 28)
        self.draws += 1
        return result

    def random(self) -> float:
        """Return a uniform float in [0.0, 1.0)."""
        return (self.next_u64() >> 11) * (1.0 / (1 << 53))

    def randint(self, low: int, high: int) -> int:
        """Return a uniform integer N such that low <= N <= high."""
        if low > high:
            raise ValueError(f"Empty range [{low}, {high}]")
        span = high - low + 1
        return low + int(self.random() * span)

    def randrange(self, start: int, stop: int | None = None, step: int = 1) -> int:
        """Return a randomly selected integer from range(start, stop, step)."""
        if stop is None:
            start, stop = 0, start
        width = stop - start
        if step == 1:
            if width <= 0:
                raise ValueError("Empty range for randrange")
            return start + int(self.random() * width)
        n = (width + step - (1 if step > 0 else -1)) // step
        if n <= 0:
            raise ValueError("Empty range for randrange")
        return start + step * int(self.random() * n)

    def bernoulli(self, p: float) -> bool:
        """Return True with probability p."""
        if p <= 0.0:
            return False
        if p >= 1.0:
            return True
        return self.random() < p

    def uniform(self, low: float, high: float) -> float:
        """Return a uniform float in [low, high)."""
        return low + (high - low) * self.random()

    def normal(self, mean: float = 0.0, std: float = 1.0) -> float:
        """Return a Gaussian variate via Box-Muller transform."""
        u1 = max(1e-12, self.random())
        u2 = self.random()
        z0 = math.sqrt(-2.0 * math.log(u1)) * math.cos(2.0 * math.pi * u2)
        return mean + std * z0

    def exponential(self, rate: float = 1.0) -> float:
        """Return an exponentially distributed variate with given rate lambda."""
        if rate <= 0.0:
            raise ValueError("Rate must be positive")
        u = max(1e-12, 1.0 - self.random())
        return -math.log(u) / rate

    def pareto_latency(self, scale: float = 1.0, alpha: float = 2.0, cap: float = 50.0) -> float:
        """Return a bounded heavy-tailed Pareto latency sample."""
        u = max(1e-12, 1.0 - self.random())
        val = scale / (u ** (1.0 / alpha))
        return min(cap, val)

    def choice(self, seq: Sequence[T]) -> T:
        """Select a deterministic element from a non-empty sequence."""
        if not seq:
            raise IndexError("Cannot choose from an empty sequence")
        return seq[int(self.random() * len(seq))]

    def weighted_choice(self, items: Sequence[T], weights: Sequence[float]) -> T:
        """Select an item proportional to positive numeric weights."""
        if not items or len(items) != len(weights):
            raise ValueError("Items and weights must be non-empty and equal length")
        total = sum(max(0.0, w) for w in weights)
        if total <= 0.0:
            return self.choice(items)
        target = self.random() * total
        upto = 0.0
        for item, weight in zip(items, weights):
            upto += max(0.0, weight)
            if target <= upto:
                return item
        return items[-1]

    def shuffle(self, items: List[T]) -> List[T]:
        """Shuffle a list in place via Fisher-Yates and return it."""
        for i in range(len(items) - 1, 0, -1):
            j = int(self.random() * (i + 1))
            items[i], items[j] = items[j], items[i]
        return items

    def sample(self, population: Sequence[T], k: int) -> List[T]:
        """Return k unique elements sampled without replacement."""
        if k < 0 or k > len(population):
            raise ValueError("Sample size out of bounds")
        pool = list(population)
        self.shuffle(pool)
        return pool[:k]

    def rand_bytes(self, n: int) -> bytes:
        """Generate n deterministic random bytes."""
        out = bytearray()
        while len(out) < n:
            val = self.next_u64()
            out.extend(val.to_bytes(8, "little"))
        return bytes(out[:n])

    def hex_id(self, length: int = 8) -> str:
        """Generate a deterministic lowercase hex identifier."""
        raw = self.rand_bytes((length + 1) // 2)
        return raw.hex()[:length]

    def to_dict(self) -> Dict[str, Any]:
        """Serialize PRNG state to a JSON-compatible dictionary."""
        return {"seed": self.seed, "s0": self._s0, "s1": self._s1, "draws": self.draws}

    @classmethod
    def from_dict(cls, data: Dict[str, Any]) -> "DeterministicRNG":
        """Reconstruct a DeterministicRNG from serialized state."""
        rng = cls(data["seed"])
        rng._s0 = int(data["s0"])
        rng._s1 = int(data["s1"])
        rng.draws = int(data["draws"])
        return rng
