"""Charts from the benchmark CSVs (plan §12).

    py -m bench.plot                    results/raw/*.csv -> results/charts/*.png, and tables

The files are checked first: a wrong column or an unverified download must not end up in a
chart. Points are means, and the thin bars show the standard deviation of the repeats.
"""

import argparse
import csv
import json
import math
import statistics
import sys
from collections import defaultdict
from pathlib import Path
from typing import Callable, Iterable

from bench.make_files import MB
from bench.rtt_test import BUSY, IDLE, RTT_COLUMNS
from bench.run_matrix import FAULT, HETERO, KIB, LIMITED, MULTI_PC, SINGLE_PC, THROUGHPUT_COLUMNS, UNLIMITED

ROOT = Path(__file__).resolve().parent.parent
INK, DIM, GRID, AXIS = "#191919", "#666666", "#e7e7e7", "#c2c2c2"
# Sizes and source counts are ordered, so they are shades of one colour: more is darker.
SHADES = ("#84b9f3", "#519ced", "#2370cd", "#0f4a96", "#0b2c5c")
# Things that are merely different. Tested with a tool for people with colour blindness.
COLOURS = ("#257de0", "#f47230", "#00b894")


class CsvError(Exception):
    """A results file is not what plan §12 describes."""


# --------------------------------------------------------------------- reading

def _number(low: float, whole: bool = False) -> Callable[[str], float]:
    def convert(text: str) -> float:
        value = int(text) if whole else float(text)
        if not math.isfinite(value) or value < low:
            raise ValueError(f"{text} is out of range")
        return value
    return convert


def _one_of(*allowed: str) -> Callable[[str], str]:
    def convert(text: str) -> str:
        if text not in allowed:
            raise ValueError(f"{text!r} is not one of {', '.join(allowed)}")
        return text
    return convert


def _per_source(text: str) -> dict[str, float]:
    """{"a1b2": 40, "c3d4": 35}"""
    value = json.loads(text)
    if not isinstance(value, dict) or not value or not all(type(n) in (int, float) and n >= 0 for n in value.values()):
        raise ValueError(f"{text} is not a list of sources")
    return value


def _limit(text: str) -> float | dict[str, float]:
    """One number for all sources (0 = no limit), or in `hetero` mode one for each."""
    return _per_source(text) if text.startswith("{") else _number(0)(text)


def _verified(text: str) -> bool:
    if text != "True":
        raise ValueError(f"the download was not verified: {text}")
    return True


_SETUP = _one_of(SINGLE_PC, MULTI_PC)
_TINY = 1e-9                                # a time can't be 0
_THROUGHPUT = dict(zip(THROUGHPUT_COLUMNS, (
    str, str, _SETUP, _one_of(UNLIMITED, LIMITED, HETERO, FAULT), _number(1, True), _number(1, True), _number(1, True),
    _limit, _number(1, True), _number(_TINY), _number(0), _number(_TINY), _per_source, _number(0, True), _verified)))
_RTT = dict(zip(RTT_COLUMNS, (str, str, _SETUP, _one_of(IDLE, BUSY), _number(1, True), _number(1, True), _number(_TINY))))


def _load(path: Path, columns: dict[str, Callable]) -> list[dict]:
    try:
        with open(path, newline="", encoding="utf-8") as f:
            header, *lines = list(csv.reader(f)) or [[]]
    except (OSError, UnicodeDecodeError) as e:
        raise CsvError(f"can't read {path}: {e}") from e
    if header != list(columns):
        raise CsvError(f"{path}: the columns must be exactly {','.join(columns)}, but they are {','.join(header)}")
    if not lines:
        raise CsvError(f"{path} has no results")
    rows = []
    for number, line in enumerate(lines, 2):
        if len(line) != len(columns) or not all(line):
            raise CsvError(f"{path}, line {number}: a field is missing or empty")
        row = {}
        for (column, convert), text in zip(columns.items(), line):
            try:
                row[column] = convert(text)
            except ValueError as e:
                raise CsvError(f"{path}, line {number}, {column}: {e}") from e
        rows.append(row)
    return rows


def load_throughput(path: Path) -> list[dict]:
    return _load(path, _THROUGHPUT)


def load_rtt(path: Path) -> list[dict]:
    return _load(path, _RTT)


# ----------------------------------------------------------------------- maths

def throughput(row: dict) -> float:
    """MB/s"""
    return row["file_size_bytes"] / MB / row["duration_s"]


def mean_std(values: Iterable[float]) -> tuple[float, float]:
    """Mean and sample standard deviation (0 for a single value)."""
    values = list(values)
    return statistics.fmean(values), statistics.stdev(values) if len(values) > 1 else 0.0


def speedup(durations: dict[int, list[float]]) -> dict[int, float]:
    """S(n) = T(1) / T(n), from the mean durations with n sources."""
    base = statistics.fmean(durations[1])
    return {n: base / statistics.fmean(times) for n, times in sorted(durations.items())}


def efficiency(speedups: dict[int, float]) -> dict[int, float]:
    """E(n) = S(n) / n. 1.0 means that every source is fully used."""
    return {n: s / n for n, s in speedups.items()}


def experiment(rows: list[dict], name: str) -> list[dict]:
    """The rows of one experiment. The run_id starts with its name."""
    return [r for r in rows if r["run_id"].split("-")[0] == name]


def grouped(rows: list[dict], *columns: str) -> dict:
    """Rows by the value of one column, or by a tuple of values, in ascending order."""
    groups = defaultdict(list)
    for row in rows:
        groups[tuple(row[c] for c in columns) if len(columns) > 1 else row[columns[0]]].append(row)
    return dict(sorted(groups.items()))


# ---------------------------------------------------------------------- charts

def _figure(panels: int = 1):
    from matplotlib.figure import Figure    # here, so the checks and the maths work without matplotlib

    figure = Figure(figsize=(6.4 * panels, 4.4), dpi=160, layout="constrained")
    axes = figure.subplots(1, panels, squeeze=False)[0]
    for ax in axes:
        ax.spines[["top", "right"]].set_visible(False)
        ax.spines[["left", "bottom"]].set_color(AXIS)
        ax.tick_params(colors=DIM, length=0)
        ax.grid(axis="y", color=GRID, linewidth=0.8)
        ax.set_axisbelow(True)
        ax.xaxis.label.set_color(DIM)
        ax.yaxis.label.set_color(DIM)
    return figure, axes


def _title(ax, title: str, x: str, y: str) -> None:
    ax.set_title(title, loc="left", color=INK, fontsize=11, fontweight="bold")
    ax.set_xlabel(x)
    ax.set_ylabel(y)


def _lines(ax, rows: list[dict], line: str, x: str, label: Callable, x_value: Callable) -> None:
    """One line for each value of `line`: mean throughput over `x`."""
    groups = grouped(rows, line)
    for i, (value, some) in enumerate(groups.items()):
        points = [(x_value(at), *mean_std(map(throughput, runs))) for at, runs in grouped(some, x).items()]
        shade = SHADES[round(i * (len(SHADES) - 1) / max(1, len(groups) - 1))]
        ax.errorbar(*zip(*[(a, m) for a, m, _ in points]), yerr=[s for _, _, s in points], label=label(value), color=shade,
                    linewidth=2, marker="o", markersize=8, markeredgecolor="white", markeredgewidth=1.5, elinewidth=1)
    ax.set_ylim(bottom=0)


def _legend(ax, title: str | None = None, reverse: bool = False) -> None:
    """reverse=True: from top to bottom, as the lines or bars are in the chart."""
    ax.set_ylim(top=ax.get_ylim()[1] * 1.2)             # some room for it
    handles, labels = ax.get_legend_handles_labels()
    step = -1 if reverse else 1
    legend = ax.legend(handles[::step], labels[::step], title=title, frameon=False, labelcolor=DIM, fontsize=9,
                       title_fontsize=9, loc="upper left")
    legend.get_title().set_color(DIM)


def _limit_text(rows: list[dict]) -> str:
    return f"{rows[0]['upload_limit_bps'] / MB:g} MB/s per source"


def _panels(rows: list[dict]) -> list[tuple[str, list[dict]]]:
    """E2 is the main result; E1 shows what one computer can do without limits."""
    limited, unlimited = experiment(rows, "E2"), experiment(rows, "E1")
    laptops = rows[0]["setup"] == MULTI_PC
    return [(name, some) for name, some in (
        (f"Upload limit {_limit_text(limited)}{' (several laptops)' * laptops}" if limited else "", limited),
        (f"No limit ({'several laptops' if laptops else 'all nodes on one PC'})", unlimited)) if some]


def throughput_vs_peers(rows: list[dict]):
    panels = _panels(rows)
    figure, axes = _figure(len(panels))
    for ax, (name, some) in zip(axes, panels):
        counts = sorted({r["num_sources"] for r in some})
        if some[0]["mode"] == LIMITED:
            limit = some[0]["upload_limit_bps"] / MB
            ax.plot(counts, [n * limit for n in counts], color=DIM, linewidth=1.5, dashes=(6, 4), zorder=1,
                    label="sum of the limits")
        _lines(ax, some, "file_size_bytes", "num_sources", lambda v: f"{v / MB:g} MB", lambda v: v)
        ax.set_xticks(counts)
        _title(ax, name, "Number of sources", "Throughput (MB/s)")
        _legend(ax, "File size")
    return figure


def throughput_vs_size(rows: list[dict]):
    panels = _panels(rows)
    figure, axes = _figure(len(panels))
    for ax, (name, some) in zip(axes, panels):
        _lines(ax, some, "num_sources", "file_size_bytes", lambda n: f"{n} source{'s' * (n > 1)}", lambda v: v / MB)
        sizes = sorted({r["file_size_bytes"] / MB for r in some})
        ax.set_xscale("log")
        ax.set_xticks(sizes, [f"{s:g}" for s in sizes])
        ax.minorticks_off()
        _title(ax, name, "File size (MB)", "Throughput (MB/s)")
        _legend(ax, reverse=True)
    return figure


def speedup_vs_peers(rows: list[dict]):
    figure, (ax,) = _figure()
    panels = _panels(rows)
    size = max(r["file_size_bytes"] for _, some in panels for r in some)
    counts = sorted({r["num_sources"] for _, some in panels for r in some})
    ax.plot(counts, counts, color=DIM, linewidth=1.5, dashes=(6, 4), label="ideal: n sources, n times as fast")
    for colour, (name, some) in zip(COLOURS, panels):
        by_count = grouped([r for r in some if r["file_size_bytes"] == size], "num_sources")
        s = speedup({n: [r["duration_s"] for r in runs] for n, runs in by_count.items()})
        ax.plot(list(s), list(s.values()), label=name, color=colour, linewidth=2, marker="o", markersize=8,
                markeredgecolor="white", markeredgewidth=1.5)
        last = max(s)
        ax.annotate(f"{s[last]:.2f}×", (last, s[last]), xytext=(8, -4), textcoords="offset points", color=INK, fontsize=9)
    ax.set_xticks(counts)
    ax.set_ylim(bottom=0)
    _title(ax, f"Speedup for a {size / MB:g} MB file", "Number of sources", "Speedup T(1) / T(n)")
    _legend(ax)
    return figure


def chunks_per_peer(rows: list[dict]):
    rows = experiment(rows, "E3")
    figure, (ax,) = _figure()
    limits = [sorted(r["upload_limit_bps"].values()) for r in rows]
    if any(some != limits[0] for some in limits):
        raise CsvError("the E3 runs have different upload limits, so they can't share one chart")
    bottom = [0.0] * len(rows)
    for colour, limit in zip(COLOURS, limits[0]):
        counts = [r["chunks_per_peer"][i] for r in rows for i, li in r["upload_limit_bps"].items() if li == limit]
        ax.bar(range(1, len(rows) + 1), counts, bottom=bottom, width=0.5, color=colour, edgecolor="white", linewidth=2,
               label=f"source with {limit / MB:g} MB/s ({sum(counts) / sum(sum(r['chunks_per_peer'].values()) for r in rows):.0%}"
                     f" of the chunks, {limit / sum(limits[0]):.0%} of the total limit)")
        for x, (low, count) in enumerate(zip(bottom, counts), 1):
            ax.text(x, low + count / 2, str(count), ha="center", va="center", color="white", fontsize=9)
        bottom = [low + count for low, count in zip(bottom, counts)]
    ax.set_xticks(range(1, len(rows) + 1))
    ax.set_xlim(0.4, max(len(rows), 3) + 0.6)
    _title(ax, f"Who sent the {rows[0]['file_size_bytes'] / MB:g} MB file", "Run", "Chunks sent (number)")
    _legend(ax, reverse=True)
    return figure


def rtt_idle_vs_transfer(rows: list[dict]):
    figure, (ax,) = _figure()
    by_condition = grouped(rows, "condition")
    names = {IDLE: "Idle network", BUSY: "During a download"}
    shown = [(names[c], [r["rtt_ms"] for r in by_condition[c]]) for c in names if c in by_condition]
    boxes = ax.boxplot([values for _, values in shown], widths=0.35, patch_artist=True, showfliers=True,
                       medianprops=dict(color=INK, linewidth=1.5), whiskerprops=dict(color=DIM), capprops=dict(color=DIM),
                       flierprops=dict(marker="o", markersize=3, markerfacecolor=DIM, markeredgecolor="none", alpha=0.5))
    for box, colour in zip(boxes["boxes"], COLOURS):
        box.set(facecolor=colour, edgecolor=colour, alpha=0.75)
    for x, (_, values) in enumerate(shown, 1):
        ax.annotate(f"median {statistics.median(values):.2f} ms", (x, statistics.median(values)), xytext=(42, -3),
                    textcoords="offset points", color=INK, fontsize=9)
    ax.set_xticks(range(1, len(shown) + 1), [f"{name}\n({len(values)} messages)" for name, values in shown])
    ax.set_xlim(0.5, len(shown) + 0.8)
    ax.set_ylim(bottom=0)
    _title(ax, "Message delay (send → ACK)", "Condition", "Round-trip time (ms)")
    return figure


# ---------------------------------------------------------------------- tables

def tables(rows: list[dict]) -> str:
    """All results as text, also for the experiments without a chart (E4, E6, E7)."""
    out = []
    for name in ("E1", "E2"):
        some = experiment(rows, name)
        if not some:
            continue
        out.append(f"\n{name} ({'no limit' if name == 'E1' else _limit_text(some)})\n"
                   f"{'size':>7} {'sources':>8} {'runs':>5} {'time (s)':>16} {'MB/s':>16} {'speedup':>8} {'efficiency':>11}")
        for size, runs in grouped(some, "file_size_bytes").items():
            by_count = {n: [r["duration_s"] for r in rs] for n, rs in grouped(runs, "num_sources").items()}
            s = speedup(by_count) if 1 in by_count else {}
            for n, times in by_count.items():
                out.append(f"{size / MB:>4g} MB {n:>8} {len(times):>5} {_pm(times):>16} "
                           f"{_pm(size / MB / t for t in times):>16} "
                           + (f"{s[n]:>8.2f} {efficiency(s)[n]:>11.0%}" if s else ""))
    if fault := experiment(rows, "E4"):
        size, limit = fault[0]["file_size_bytes"], fault[0]["upload_limit_bps"]
        normal = [r["duration_s"] for r in experiment(rows, "E2") if (r["file_size_bytes"], r["num_sources"],
                  r["upload_limit_bps"]) == (size, fault[0]["num_sources"], limit)]
        times = [r["duration_s"] for r in fault]
        out.append(f"\nE4 (1 of {fault[0]['num_sources']} sources killed at 50%, {size / MB:g} MB): "
                   f"{len(times)} of {len(times)} downloads complete and verified, {_pm(times)} s"
                   + (f"; without a failure {_pm(normal)} s, so {statistics.fmean(times) - statistics.fmean(normal):+.2f} s"
                      if normal else ""))
    if sizes := experiment(rows, "E6"):
        out.append("\nE6 (chunk size)")
        out += [f"{chunk / KIB:>5g} KiB  {_pm(map(throughput, runs)):>16} MB/s"
                for chunk, runs in grouped(sizes, "chunk_size").items()]
    if flight := experiment(rows, "E7"):
        out.append("\nE7 (requests in flight per source)")
        by_number = defaultdict(list)
        for r in flight:
            by_number[r["run_id"].split("-")[1]].append(throughput(r))
        out += [f"{number:>5}      {_pm(values):>16} MB/s" for number, values in sorted(by_number.items())]
    return "\n".join(out)


def _pm(values: Iterable[float]) -> str:
    return "{:.2f} ± {:.2f}".format(*mean_std(values))


def rtt_table(rows: list[dict]) -> str:
    return "\nE5 (message delay)\n" + "\n".join(
        f"{condition:<16} {len(v):>4} messages, {_pm(v)} ms, median {statistics.median(v):.2f} ms, slowest {max(v):.2f} ms"
        for condition, v in ((c, [r["rtt_ms"] for r in some]) for c, some in grouped(rows, "condition").items()))


def make_charts(raw: Path, charts: Path) -> list[Path]:
    """Check both CSV files and draw all charts: five, and three more if there are results of several laptops."""
    everything, rtt = load_throughput(raw / "throughput.csv"), load_rtt(raw / "rtt.csv")
    rows = [r for r in everything if r["setup"] == SINGLE_PC]
    laptops = [r for r in everything if r["setup"] == MULTI_PC]
    missing = [name for name in ("E1", "E2", "E3") if not experiment(rows, name)]
    if missing:
        raise CsvError(f"no results of {', '.join(missing)}, so the charts would be incomplete")
    charts.mkdir(parents=True, exist_ok=True)
    paths = []
    for draw, data in ((throughput_vs_peers, rows), (throughput_vs_size, rows), (speedup_vs_peers, rows),
                       (chunks_per_peer, rows), (rtt_idle_vs_transfer, rtt)):
        paths.append(charts / f"{draw.__name__}.png")
        draw(data).savefig(paths[-1])
    for draw in (throughput_vs_peers, throughput_vs_size, speedup_vs_peers) if laptops else ():
        paths.append(charts / f"{draw.__name__}_multi_pc.png")
        draw(laptops).savefig(paths[-1])
    print(tables(rows) + "\n" + rtt_table(rtt))
    if laptops:
        print("\nSeveral laptops" + tables(laptops))
    return paths


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="bench.plot", description="Draw the charts of plan §12.")
    p.add_argument("--raw", type=Path, default=ROOT / "results" / "raw", help="folder with the CSV files")
    p.add_argument("--charts", type=Path, default=ROOT / "results" / "charts", help="folder for the PNG files")
    args = p.parse_args(argv)
    if sys.stdout is not None:
        sys.stdout.reconfigure(errors="replace")        # a terminal without the ± sign
    try:
        print("\ncharts:", *make_charts(args.raw, args.charts), sep="\n  ")
    except (CsvError, ImportError) as e:
        print(f"error: {e}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
