import copy, random, sys
class ChaosSim:
    def __init__(self, seed=7, drop_p=0.25, faults=None):
        self.rng, self.drop_p, self.faults = random.Random(seed), drop_p, faults or {}
        self.t, self.wire, self.cuts, self.hist = 0, [], set(), []
        self.nodes = {k: {"pc": 0, "v": (0, 0), "in": [], "up": True} for k in "ABC"}
    def send(self, s, d, m):
        if {(s, d), (d, s)} & self.cuts or self.rng.random() < self.drop_p: return f"DROP({s}->{d})"
        self.wire.append((at := self.t + self.rng.randint(1, 3), s, d, m)); return f"{s}->{d}{m}@{at}"
    def step(self):
        for op, x in self.faults.get(self.t, []):
            getattr(self.cuts, "add" if op == "cut" else "discard")(x) if op in ("cut", "heal") else self.nodes[x].update(up=(op == "boot"))
        due, self.wire = [p for p in self.wire if p[0] <= self.t], [p for p in self.wire if p[0] > self.t]
        for _, s, d, m in due:
            if self.nodes[d]["up"] and not ({(s, d), (d, s)} & self.cuts): self.nodes[d]["in"].append(m)
        ready = [k for k, n in self.nodes.items() if n["up"]]; self.rng.shuffle(ready); ev = []
        for k in ready:
            n = self.nodes[k]; n["pc"] += 1; n["v"] = max([n["v"], *n["in"]]); n["in"].clear()
            if k in "AB" and n["pc"] in (1, 3, 5): n["v"] = (n["v"][0] + 1, 1 if k == "A" else 2)
            ev.append(f"{k}{n['v']}:{self.send(k, self.rng.choice([x for x in 'ABC' if x != k]), n['v'])}")
        self.hist = self.hist[:self.t] + [copy.deepcopy((self.t, self.nodes, self.wire, self.cuts, self.rng.getstate()))]
        self.t += 1; return ev
    def travel(self, t):
        _, self.nodes, self.wire, self.cuts, rs = copy.deepcopy(self.hist[t]); self.t = t + 1; self.rng.setstate(rs)
        return {k: n["v"] for k, n in self.nodes.items()}, len(self.wire), sorted(self.cuts)
sim = ChaosSim(7, 0.25, {2: [("cut", ("A", "B")), ("cut", ("A", "C"))], 4: [("crash", "C")], 6: [("boot", "C"), ("heal", ("A", "B")), ("heal", ("A", "C"))]})
for _ in range(12): print(f"t={sim.t}", sim.step())
snap = copy.deepcopy(sim.nodes); print("TRAVEL:", sim.travel(int(sys.argv[1]) if len(sys.argv) > 1 else 3))
while sim.t < 12: print(f"replay t={sim.t}", sim.step())
assert sim.nodes == snap; print("Replay verified:", {k: n["v"] for k, n in sim.nodes.items()})
