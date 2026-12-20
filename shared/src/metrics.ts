// Metrics in the Prometheus text format, served by gateways and store nodes under /metrics.
export type Labels = Record<string, string>;

const MS_BUCKETS = [1, 2, 5, 10, 20, 50, 100, 200, 500, 1000, 5000];
const labelText = (l: Labels) => `{${Object.entries(l).map(([k, v]) => `${k}="${v}"`).join(",")}}`;

export class Histogram {
  private counts = MS_BUCKETS.map(() => 0);
  private sum = 0;
  private count = 0;
  readonly name: string;
  readonly help: string;

  constructor(name: string, help: string) {
    this.name = name;
    this.help = help;
  }

  observe(ms: number): void {
    const i = MS_BUCKETS.findIndex((b) => ms <= b);
    if (i >= 0) this.counts[i]!++;
    this.sum += ms;
    this.count++;
  }

  render(l: Labels): string {
    let out = `# HELP ${this.name} ${this.help}\n# TYPE ${this.name} histogram\n`;
    let acc = 0;
    MS_BUCKETS.forEach((b, i) => {
      acc += this.counts[i]!;
      out += `${this.name}_bucket${labelText({ ...l, le: String(b) })} ${acc}\n`;
    });
    out += `${this.name}_bucket${labelText({ ...l, le: "+Inf" })} ${this.count}\n`;
    return out + `${this.name}_sum${labelText(l)} ${this.sum}\n${this.name}_count${labelText(l)} ${this.count}\n`;
  }
}

// Names ending in _total are counters, all others gauges
export function renderMetrics(labels: Labels, samples: { name: string; help: string; value: number }[], histograms: Histogram[] = []): string {
  const lines = samples.map((s) => `# HELP ${s.name} ${s.help}\n# TYPE ${s.name} ${s.name.endsWith("_total") ? "counter" : "gauge"}\n${s.name}${labelText(labels)} ${s.value}\n`);
  return lines.join("") + histograms.map((h) => h.render(labels)).join("");
}
