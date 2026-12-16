// Metrics in the Prometheus text format, served by gateways and store nodes under /metrics.
export type Labels = Record<string, string>;

const MS_BUCKETS = [0.5, 1, 2, 3, 5, 7.5, 10, 15, 20, 30, 50, 75, 100, 150, 250, 500, 1000, 2500, 5000];
const labelText = (l: Labels) => {
  const parts = Object.entries(l).map(([k, v]) => `${k}="${v.replace(/[\\"\n]/g, "_")}"`);
  return parts.length ? `{${parts.join(",")}}` : "";
};

export class Histogram {
  private series = new Map<string, { labels: Labels; counts: number[]; sum: number; count: number }>();
  readonly name: string;
  readonly help: string;

  constructor(name: string, help: string) {
    this.name = name;
    this.help = help;
  }

  observe(ms: number, labels: Labels = {}): void {
    const key = labelText(labels);
    let s = this.series.get(key);
    if (!s) this.series.set(key, (s = { labels, counts: MS_BUCKETS.map(() => 0), sum: 0, count: 0 }));
    const i = MS_BUCKETS.findIndex((b) => ms <= b);
    if (i >= 0) s.counts[i]!++;
    s.sum += ms;
    s.count++;
  }

  render(base: Labels): string {
    let out = `# HELP ${this.name} ${this.help}\n# TYPE ${this.name} histogram\n`;
    for (const s of this.series.values()) {
      const l = { ...base, ...s.labels };
      let acc = 0;
      MS_BUCKETS.forEach((b, i) => {
        acc += s.counts[i]!;
        out += `${this.name}_bucket${labelText({ ...l, le: String(b) })} ${acc}\n`;
      });
      out += `${this.name}_bucket${labelText({ ...l, le: "+Inf" })} ${s.count}\n`;
      out += `${this.name}_sum${labelText(l)} ${s.sum}\n${this.name}_count${labelText(l)} ${s.count}\n`;
    }
    return out;
  }
}

export interface Sample {
  name: string;
  type: "counter" | "gauge";
  help: string;
  value: number;
}

export function renderMetrics(base: Labels, samples: Sample[], histograms: Histogram[]): string {
  const simple = samples.map((s) => `# HELP ${s.name} ${s.help}\n# TYPE ${s.name} ${s.type}\n${s.name}${labelText(base)} ${s.value}\n`);
  const cpu = process.cpuUsage();
  simple.push(`# TYPE process_cpu_seconds_total counter\nprocess_cpu_seconds_total${labelText(base)} ${(cpu.user + cpu.system) / 1e6}\n`);
  simple.push(`# TYPE process_resident_memory_bytes gauge\nprocess_resident_memory_bytes${labelText(base)} ${process.memoryUsage.rss()}\n`);
  return simple.join("") + histograms.map((h) => h.render(base)).join("");
}
