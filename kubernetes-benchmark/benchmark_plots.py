"""Plot workload summaries and individual or averaged timelines."""

from bisect import bisect_right
from collections import defaultdict
from dataclasses import dataclass, field
from math import ceil, isfinite, nan
from statistics import mean

from matplotlib.figure import Figure

from benchmark_results import (LATENCY_LABELS, MIB, NS, achieved_latencies_ms,
                               latency_observations, percentiles, summary)


TITLES = {
    "network": "Network usage per replica",
    "cpu": "CPU time per replica",
    "sweep": "Commit throughput versus commit latency",
    "sweep_mean": "Commit throughput versus mean commit latency",
    "network_achieved": "Network usage per replica versus achieved throughput",
    "cpu_achieved": "CPU time per replica versus achieved throughput",
    "latency": "Commit latency over time",
    "throughput": "Commit throughput over time",
    "memory": "Log memory over time",
    "cpu_time": "CPU usage over time",
}

ACHIEVED_GRAPHS = ("sweep", "sweep_mean", "network_achieved", "cpu_achieved")

PALETTE = ("#1f77b4", "#d95f02", "#2ca02c", "#9467bd", "#8c564b", "#e377c2",
           "#7f7f7f", "#bcbd22", "#17becf", "#d62728")


# Protocol identity stays recognizable when colors or legend order change.
PROTOCOL_PATTERNS = {
    "commit": ("o", "///"),
    "creek": ("s", "xxx"),
    "timestamp": ("x", "..."),
}
FALLBACK_PATTERNS = (("^", "+++"), ("D", "ooo"), ("v", "---"), ("P", "***"))


def protocol_pattern(protocol, index=0):
    return PROTOCOL_PATTERNS.get(protocol, FALLBACK_PATTERNS[index % len(FALLBACK_PATTERNS)])


@dataclass
class PlotOptions:
    style: str = "line"
    window: float = 1.0
    step: float = 0.5
    start: float = 0.0
    end: float | None = None
    measurement_start: float | None = None
    measurement_end: float | None = None
    include_uncommitted: bool = False
    latency_mode: str = "commit"
    titles: dict = field(default_factory=dict)
    colors: dict = field(default_factory=dict)
    labels: dict = field(default_factory=dict)
    order: dict = field(default_factory=dict)
    ylimits: dict = field(default_factory=dict)

    def color(self, key, index):
        return self.colors.get(key, PALETTE[index % len(PALETTE)])

    def label(self, key, default):
        return self.labels.get(key, default)


def chart(options, key, xlabel, ylabel):
    figure = Figure(figsize=(8, 4), layout="constrained")
    axis = figure.subplots()
    title = TITLES[key]
    if key in ("latency", "sweep", "sweep_mean") and options.latency_mode == "queue_commit":
        title = title.lower().replace("commit latency", "queue + commit latency").capitalize()
    axis.set(title=options.titles.get(key, title), xlabel=xlabel, ylabel=ylabel)
    axis.grid(alpha=0.2)
    figure.benchmark_data = {"schema_version": 1, "graph": key, "series": [], "annotations": []}
    if key in ("latency", "sweep", "sweep_mean"):
        figure.benchmark_data["latency_mode"] = options.latency_mode
    if key in ACHIEVED_GRAPHS:
        figure.benchmark_data["measurement_interval"] = {
            "start_s": options.measurement_start, "end_s": options.measurement_end,
            "throughput_method": "interpolated cumulative counter delta / interval seconds",
            "enabled": options.measurement_start is not None or options.measurement_end is not None,
            "blank_end": "reference replica drain time",
        }
        if key in ("sweep", "sweep_mean"):
            figure.benchmark_data["measurement_interval"]["latency_selection"] = "commit time in (start, end]"
    return figure, axis


def record_series(axis, x, y, *, protocol, label, kind="line", **metadata):
    """Keep semantic x values (including bar categories) alongside plot data."""
    axis.figure.benchmark_data["series"].append({
        "protocol": protocol, "label": label, "kind": kind, **metadata,
        "points": [{"x": float(a) if isfinite(a) else None,
                    "y": float(b) if isfinite(b) else None} for a, b in zip(x, y)],
    })


def legend(axis):
    if axis.get_legend_handles_labels()[0]:
        axis.legend(fontsize="small")


def note_unavailable(figure, runs, options):
    if options.latency_mode == "queue_commit":
        missing = sorted(run.name for run in runs if not run.has_queue_waits)
        figure.benchmark_data["unavailable_queue_wait_runs"] = missing
        if missing:
            figure.supxlabel(f"Queue waiting unavailable for {len(missing)} run(s)", fontsize="small")


def latency_label(options):
    if options.include_uncommitted and options.latency_mode == "commit":
        return "Latency lower bound"
    return LATENCY_LABELS[options.latency_mode]


def comparison_plots(runs, basis, sweep, options):
    if not runs:
        return []
    if sweep:
        xlabel = "Offered operations/s" if basis == "total" else "Offered operations/s per replica"
    else:
        xlabel = "Configured replica count"
    grouped = defaultdict(lambda: defaultdict(list))
    summaries = {}
    for run in runs:
        x = run.load(basis) if sweep else run.replicas
        grouped[run.implementation][x].append(run)
        summaries[run.name] = summary(run, options.measurement_start, options.measurement_end)
    offered_resources = {
        implementation: {x: [summaries[run.name] for run in matching] for x, matching in points.items()}
        for implementation, points in grouped.items()
    }
    series = comparison_series(grouped, options)
    figures = resource_plots(offered_resources, series, options, xlabel)
    if not sweep:
        return figures

    achieved_xlabel = "Achieved committed updates/s"
    latency, latency_ax = chart(options, "sweep", achieved_xlabel, f"{latency_label(options)} (ms)")
    for (protocol, image), label, color, marker, _ in series:
        points = grouped[protocol, image]
        xs = sorted(points)
        rate_cuts = {}
        for x in xs:
            rates, cuts = [], []
            for run in points[x]:
                rate = summaries[run.name]["throughput"]
                args = (run, options.include_uncommitted, options.measurement_start, options.measurement_end)
                if not isfinite(rate):
                    continue
                commit = achieved_latencies_ms(*args)
                if commit:
                    rates.append(rate)
                delays = commit if options.latency_mode == "commit" else achieved_latencies_ms(
                    *args, mode=options.latency_mode)
                if delays:
                    cuts.append(percentiles(delays))
            if cuts:
                rate_cuts[x] = mean(rates), cuts
        for p, linestyle in ((50, "-"), (95, "--"), (99, ":")):
            if rate_cuts:
                achieved = [rate for rate, _ in rate_cuts.values()]
                values = [mean(cut[p] for cut in cuts) for _, cuts in rate_cuts.values()]
                latency_ax.plot(achieved, values, linestyle, marker=marker, color=color,
                                label=f"{label} p{p}")
                record_series(latency_ax, achieved, values, protocol=protocol,
                              label=f"{label} p{p}", image=image, percentile=p,
                              include_uncommitted=options.include_uncommitted and options.latency_mode == "commit")
    if "sweep" in options.ylimits:
        latency_ax.set_ylim(*options.ylimits["sweep"])
    legend(latency_ax)
    if not latency_ax.lines:
        latency_ax.text(0.5, 0.5, "No latency observations", transform=latency_ax.transAxes,
                        ha="center")
    note_unavailable(latency, runs, options)
    figures.extend((latency, mean_commit_latency_plot(runs, basis, options)))

    achieved_resources = defaultdict(lambda: defaultdict(list))
    for implementation, points in offered_resources.items():
        for samples in points.values():
            available = [sample for sample in samples if isfinite(sample["throughput"])]
            if available:
                rate = mean(sample["throughput"] for sample in available)
                achieved_resources[implementation][rate].extend(available)
    figures.extend(resource_plots(achieved_resources, series, options, achieved_xlabel, suffix="_achieved"))
    return figures


def comparison_series(grouped, options):
    protocols = sorted({protocol for protocol, _ in grouped})
    ordered = sorted(grouped, key=lambda key: (options.order.get(key[0], 0), key))
    series = []
    for protocol, image in ordered:
        index = protocols.index(protocol)
        label = options.label(protocol, protocol)
        if sum(key[0] == protocol for key in grouped) > 1:
            label = f"{label} / {image}"
        color = options.color(protocol, index)
        marker, hatch = protocol_pattern(protocol, index)
        series.append(((protocol, image), label, color, marker, hatch))
    return series


def resource_plots(grouped, series, options, xlabel, suffix=""):
    series = [entry for entry in series if entry[0] in grouped]
    axis_values = sorted({x for points in grouped.values() for x in points})
    positions = {value: index for index, value in enumerate(axis_values)}
    figures = []
    for metric, ylabel in (("network", "Mean RX + TX (MiB)"), ("cpu", "Mean CPU time (s)")):
        key = metric + suffix
        figure, axis = chart(options, key, xlabel, ylabel)
        for index, ((protocol, image), label, color, marker, hatch) in enumerate(series):
            points = grouped[protocol, image]
            xs = sorted(points)
            values = [mean(sample[metric] for sample in points[x]) for x in xs]
            if options.style == "bar":
                width = 0.8 / len(series)
                xs_bar = [positions[x] - 0.4 + (index + 0.5) * width for x in xs]
                axis.bar(xs_bar, values, width, color=color, label=label,
                         hatch=hatch, edgecolor="black", linewidth=0.6)
            else:
                axis.plot(xs, values, marker=marker, color=color, label=label)
            record_series(axis, xs, values, protocol=protocol, label=label,
                          kind=options.style, image=image, metric=metric)
        if options.style == "bar" and axis_values:
            tick_labels = [f"{value:.6g}" for value in axis_values] if suffix else axis_values
            axis.set_xticks(range(len(axis_values)), tick_labels)
        if key in options.ylimits:
            axis.set_ylim(*options.ylimits[key])
        if not series:
            axis.text(0.5, 0.5, "No achieved throughput observations", transform=axis.transAxes, ha="center")
        legend(axis)
        figures.append(figure)
    return figures


def mean_commit_latency_plot(runs, basis, options):
    """Pool all committed-operation latencies per protocol and offered load.

    Pending operations are excluded even when lower bounds are enabled for the
    other plots. Throughput is averaged across runs contributing commit samples.
    """
    figure, axis = chart(options, "sweep_mean", "Achieved committed updates/s",
                         f"Mean {LATENCY_LABELS[options.latency_mode].lower()} (ms; all committed operations)")
    grouped = defaultdict(lambda: defaultdict(list))
    for run in runs:
        grouped[run.config["protocol"]][run.load(basis)].append(run)
    indices = {protocol: index for index, protocol in enumerate(sorted(grouped))}
    for protocol in sorted(grouped, key=lambda key: (options.order.get(key, 0), key)):
        points = []
        for load, matching in sorted(grouped[protocol].items()):
            rates, delays = [], []
            for run in matching:
                args = (run, False, options.measurement_start, options.measurement_end)
                commit = achieved_latencies_ms(*args)
                rate = summary(run, options.measurement_start, options.measurement_end)["throughput"]
                if commit and isfinite(rate):
                    rates.append(rate)
                    delays.extend(commit if options.latency_mode == "commit" else
                                  achieved_latencies_ms(*args, mode=options.latency_mode))
            if delays:
                points.append((mean(rates), mean(delays)))
        if points:
            achieved, latencies = zip(*points)
            axis.plot(achieved, latencies, marker=protocol_pattern(protocol, indices[protocol])[0],
                      color=options.color(protocol, indices[protocol]),
                      label=options.label(protocol, protocol))
            record_series(axis, achieved, latencies, protocol=protocol,
                          label=options.label(protocol, protocol), aggregation="mean of all committed operations",
                          include_uncommitted=False)
    legend(axis)
    if not axis.lines:
        axis.text(0.5, 0.5, "No committed latency observations",
                  transform=axis.transAxes, ha="center")
    if "sweep_mean" in options.ylimits:
        axis.set_ylim(*options.ylimits["sweep_mean"])
    note_unavailable(figure, runs, options)
    return figure


def interpolate(xs, ys, x):
    if x < xs[0] or x > xs[-1]:
        return nan
    index = bisect_right(xs, x) - 1
    if x == xs[index]:
        return ys[index]
    span = xs[index + 1] - xs[index]
    return ys[index] + (x - xs[index]) / span * (ys[index + 1] - ys[index])


def replica_timeline(samples, pending, times, options, latency_available=True):
    elapsed = [row["elapsed_ns"] / NS for row in samples]
    if elapsed[0] > 0:
        counter_times = [0.0, *elapsed]
        prefix = [0]
    else:
        counter_times = elapsed
        prefix = []
    commits = prefix + [row["committed_updates"] for row in samples]
    cpu = prefix + [row["resources"]["cpu_time_us"] / 1_000_000 for row in samples]
    memory = [row["log_memory_bytes"] / MIB for row in samples]
    observations = [(stamp / NS, delay / 1_000_000)
                    for stamp, delay in latency_observations(samples, options.latency_mode)
                    if latency_available]
    failed = []
    if options.include_uncommitted and pending is not None:
        seal, updates = pending
        if options.latency_mode == "commit":
            observations.extend((seal / NS, (seal - started) / 1_000_000) for started, _ in updates)
        failed = sorted(started / NS for started, _ in updates)
    observations.sort()
    stamps = [stamp for stamp, _ in observations]
    curves = {key: [] for key in ("latency", "throughput", "memory", "cpu_time", "uncommitted")}
    for t in times:
        begin = max(0.0, t - options.window)
        span = t - begin
        in_window = observations[bisect_right(stamps, begin):bisect_right(stamps, t)] if t <= elapsed[-1] else []
        latency = percentiles([delay for _, delay in in_window]).get(95, nan)
        curves["latency"].append(latency)
        curves["memory"].append(interpolate(elapsed, memory, t))
        for key, data in (("throughput", commits), ("cpu_time", cpu)):
            delta = interpolate(counter_times, data, t) - interpolate(counter_times, data, begin)
            curves[key].append(delta / span if span > 0 else nan)
        missed = bisect_right(failed, t) - bisect_right(failed, begin)
        known = pending is not None and t <= pending[0] / NS
        curves["uncommitted"].append(missed / span if options.include_uncommitted and known and span > 0 else nan)
    return curves


def mean_curves(curves):
    return {key: [mean(available) if (available := [value for value in points if isfinite(value)]) else nan
                  for points in zip(*(curve[key] for curve in curves))]
            for key in curves[0]}


def timelines(runs, individual, options):
    metrics = {
        "latency": f"p95 {latency_label(options).lower()} (ms)",
        "throughput": "Updates/s" if options.include_uncommitted else "Observed committed updates/s",
        "memory": "Log memory (MiB)",
        "cpu_time": "CPU seconds per wall second",
    }
    charts = {key: chart(options, key, "Seconds since local workload start", unit)
              for key, unit in metrics.items()}
    epochs = [rows[-1]["elapsed_ns"] / NS for run in runs for rows in run.samples.values() if rows]
    observed_end = max(epochs, default=0)
    end = min(options.end, observed_end) if options.end is not None else observed_end
    step = max(options.step, (end - options.start) / 9999)
    times = []
    if end >= options.start:
        times = [options.start + i * step for i in range(ceil((end - options.start) / step))
                 if options.start + i * step < end]
        times = sorted(set(times + [end] + [epoch for epoch in epochs if options.start <= epoch <= end]))
    grouped = defaultdict(list)
    for run in runs:
        replicas = {
            replica: replica_timeline(rows, run.uncommitted.get(replica), times, options,
                                     options.latency_mode == "commit" or run.has_queue_waits)
            for replica, rows in run.samples.items() if rows
        }
        if individual:
            for replica, curves in replicas.items():
                grouped[f"Replica {replica}"].append(curves)
        elif replicas:
            # Same weight per contributing replica, then same weight per run.
            grouped[run.config["protocol"]].append(mean_curves(list(replicas.values())))
    for index, (key, group) in enumerate(sorted(grouped.items())):
        curves = mean_curves(group)
        label = options.label(key, key)
        color = options.color(key, index)
        for metric, (_, axis) in charts.items():
            if metric == "latency" and options.latency_mode == "queue_commit" and not any(map(isfinite, curves[metric])):
                continue
            axis.plot(times, curves[metric], color=color, label=label,
                      marker=("." if metric == "latency" else None) if individual else protocol_pattern(key, index)[0],
                      markevery=1 if individual else max(1, len(times) // 20))
            record_series(axis, times, curves[metric],
                          protocol=runs[0].config["protocol"] if individual else key,
                          label=label, replica=key.removeprefix("Replica ") if individual else None,
                          metric=metric, include_uncommitted=options.include_uncommitted and
                          (metric != "latency" or options.latency_mode == "commit"))
        if any(value > 0 for value in curves["uncommitted"]):
            charts["throughput"][1].plot(times, curves["uncommitted"], color=color,
                                        linestyle="--", label=f"{label} pending at seal (local)",
                                        marker=None if individual else protocol_pattern(key, index)[0],
                                        markevery=max(1, len(times) // 20))
            record_series(charts["throughput"][1], times, curves["uncommitted"],
                          protocol=runs[0].config["protocol"] if individual else key,
                          label=f"{label} pending at seal (local)", metric="uncommitted",
                          replica=key.removeprefix("Replica ") if individual else None)
    fault = runs[0].config["fault_after_s"]
    for metric, (_, axis) in charts.items():
        if metric in options.ylimits:
            axis.set_ylim(*options.ylimits[metric])
        if fault is not None:
            axis.axvline(fault, color="black", linestyle=":", label="Scheduled crash")
            axis.figure.benchmark_data["annotations"].append(
                {"kind": "vertical_line", "x": fault, "label": "Scheduled crash"})
        if options.end is not None:
            axis.set_xlim(options.start, options.end)
        elif observed_end > options.start:
            axis.set_xlim(options.start, observed_end)
        legend(axis)
    note_unavailable(charts["latency"][0], runs, options)
    return [figure for figure, _ in charts.values()]
