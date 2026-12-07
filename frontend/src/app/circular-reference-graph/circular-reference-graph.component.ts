import { CommonModule } from '@angular/common';
import {
  AfterViewInit, ChangeDetectionStrategy, ChangeDetectorRef, Component, ElementRef,
  EventEmitter, Input, NgZone, OnChanges, OnDestroy, Output, SimpleChanges, ViewChild,
} from '@angular/core';
import Panzoom, { PanzoomObject } from '@panzoom/panzoom';
import { forkJoin, Subscription } from 'rxjs';
import { CircularReferenceGraphService } from '../services/circular-reference-graph.service';
import { layoutReferenceGraph } from './circular-reference-graph.layout';
import {
  branchKey, directionsFor, edgeKey, graphLevel, GraphDirection, GraphLayout, neighborCount,
  PositionedEdge, PositionedNode, ReferenceEdge, ReferenceGraph, ReferenceNode,
} from './circular-reference-graph.models';

// Panzoom stores translations before scaling. Limit each axis independently
// so a wide, short graph can scroll horizontally and still move vertically.
function boundedAxis(offset: number, size: number, available: number, scale: number): number {
  const spare = available - size * scale;
  const center = spare / 2;
  // Allow a little movement even at exact fit. Large graphs can reach either edge.
  const travel = spare >= 0 ? Math.min(96, spare / 2 + 24) : -spare / 2 + 24;
  return Math.max((center - travel) / scale, Math.min(offset, (center + travel) / scale));
}

let nextGraphId = 0;
const defaultColor = 'var(--exchange-default-fg)';
const sourceColors = {
  NSE: 'var(--exchange-nse-fg)',
  SEBI: 'var(--exchange-sebi-fg)',
  Master: 'var(--exchange-sebi-master-fg)',
  BSE: defaultColor, RBI: defaultColor, NSDL: defaultColor, CDSL: defaultColor, Other: defaultColor,
};
type Source = keyof typeof sourceColors;

function nodeSource(node: ReferenceNode): Source {
  const issuer = (node.issuer || '').replace(/_/g, ' ').trim();
  const number = node.circular_number || '';
  if (/^(?:sebi[ -]+)?master\b/i.test(issuer)) return 'Master';
  const master = /\bmaster[\s_-]+circular\b/i.test(number)
    || /^\s*(?:subject\s*[:-]\s*)?master[\s_-]+circular\b/i.test(node.title || '');
  for (const value of [issuer, number]) {
    const code = value.toUpperCase().match(/\b(NSE|SEBI|BSE|RBI|NSDL|CDSL)\b/);
    if (code) return master && code[1] === 'SEBI' ? 'Master' : code[1] as Source;
    if (/national stock exchange/i.test(value)) return 'NSE';
    if (/securities and exchange board of india/i.test(value)) return master ? 'Master' : 'SEBI';
    if (/bombay stock exchange/i.test(value)) return 'BSE';
    if (/reserve bank of india/i.test(value)) return 'RBI';
    if (/national securities depository/i.test(value)) return 'NSDL';
    if (/central depository services/i.test(value)) return 'CDSL';
  }
  return master ? 'Master' : 'Other';
}

interface GraphTooltip { title: string; detail: string; meta: string; x: number; y: number; above: boolean; }

@Component({
  selector: 'app-circular-reference-graph',
  standalone: true,
  imports: [CommonModule],
  templateUrl: './circular-reference-graph.component.html',
  styleUrl: './circular-reference-graph.component.css',
  changeDetection: ChangeDetectionStrategy.OnPush,
})
export class CircularReferenceGraphComponent implements OnChanges, AfterViewInit, OnDestroy {
  @Input({ required: true }) circularId!: string;
  @Output() circularSelected = new EventEmitter<string>();
  @ViewChild('viewport', { static: true }) private viewport!: ElementRef<HTMLDivElement>;
  @ViewChild('stage', { static: true }) private stage!: ElementRef<HTMLDivElement>;

  readonly markerId = `reference-arrow-${++nextGraphId}`;
  readonly directionOptions: GraphDirection[] = ['outgoing', 'incoming', 'both'];
  direction: GraphDirection = 'outgoing';
  layout: GraphLayout = { nodes: [], edges: [], width: 0, height: 0 };
  readonly colors = sourceColors;
  readonly sources = new Map<string, Source>();
  legend: Source[] = [];
  loading = false;
  expanding = new Set<string>();
  error = '';
  expansionError = '';
  selectedId: string | null = null;
  hoveredNode: string | null = null;
  hoveredEdge: string | null = null;
  tooltip: GraphTooltip | null = null;
  scale = 1;
  readonly minScale = .05;
  readonly maxScale = 4;

  private readonly nodes = new Map<string, ReferenceNode>();
  private readonly edges = new Map<string, ReferenceEdge>();
  private readonly expanded = new Set<string>();
  private readonly loaded = new Set<string>();
  private requests = new Subscription();
  private panzoom?: PanzoomObject;
  private resizeObserver?: ResizeObserver;
  private frame = 0;
  private needsFit = true;
  private destroyed = false;

  constructor(private readonly service: CircularReferenceGraphService,
              private readonly zone: NgZone, private readonly cdr: ChangeDetectorRef) {}

  ngOnChanges(changes: SimpleChanges): void {
    if (changes['circularId']) this.load();
  }

  ngAfterViewInit(): void {
    this.zone.runOutsideAngular(() => {
      const stage = this.stage.nativeElement;
      const viewport = this.viewport.nativeElement;
      this.panzoom = Panzoom(stage, {
        canvas: true, minScale: this.minScale, maxScale: this.maxScale,
        setTransform: () => this.renderCamera(),
        step: .28, origin: '0 0', cursor: 'grab', excludeClass: 'panzoom-exclude',
      });
      viewport.addEventListener('wheel', this.onWheel, { passive: false });
      stage.addEventListener('panzoomchange', this.onCameraChange);
      if (typeof ResizeObserver !== 'undefined') {
        this.resizeObserver = new ResizeObserver(() => {
          if (this.needsFit) this.scheduleFit();
          else this.renderCamera();
        });
        this.resizeObserver.observe(viewport);
      }
      if (this.layout.nodes.length) this.scheduleFit();
    });
  }

  setDirection(direction: GraphDirection): void {
    if (direction === this.direction) return;
    this.direction = direction;
    this.load();
  }

  load(): void {
    this.requests.unsubscribe();
    this.requests = new Subscription();
    this.sources.clear(); this.legend = [];
    this.nodes.clear(); this.edges.clear(); this.expanded.clear(); this.loaded.clear();
    this.expanding = new Set();
    this.layout = { nodes: [], edges: [], width: 0, height: 0 };
    this.selectedId = null;
    this.clearInspection();
    this.error = ''; this.expansionError = '';
    this.needsFit = true;
    this.loading = !!this.circularId;
    if (!this.circularId) return;
    this.requests.add(this.service.getReferenceGraph(this.circularId, this.direction, 2).subscribe({
      next: graph => {
        this.merge(graph);
        for (const side of directionsFor(this.direction)) {
          this.expanded.add(branchKey(side, graph.root_id));
          for (const node of graph.nodes) {
            const level = graphLevel(node, side);
            if (level !== null && level < graph.depth_requested) {
              const key = branchKey(side, node.id);
              this.loaded.add(key);
              if (neighborCount(node, side) > 0) this.expanded.add(key);
            }
          }
        }
        this.loading = false;
        this.relayout();
        this.scheduleFit();
      },
      error: () => {
        this.loading = false;
        this.error = 'Could not load circular references.';
        this.cdr.markForCheck();
      },
    }));
    this.cdr.markForCheck();
  }

  private merge(graph: ReferenceGraph): void {
    for (const node of graph.nodes) {
      const previous = this.nodes.get(node.id);
      // Levels in expansion responses are relative to the expanded node, not
      // the original root. Layout derives distances independently from edges.
      this.nodes.set(node.id, { ...previous, ...node });
    }
    for (const edge of graph.edges) this.edges.set(edgeKey(edge), edge);
  }

  private relayout(): void {
    this.layout = layoutReferenceGraph(this.circularId, this.direction, this.nodes,
      this.edges.values(), this.expanded);
    this.sources.clear();
    for (const node of this.layout.nodes) this.sources.set(node.id, nodeSource(node));
    this.legend = Array.from(new Set(this.sources.values()));
    if (this.selectedId && !this.layout.nodes.some(node => node.id === this.selectedId)) {
      this.selectedId = null;
    }
    if (!this.needsFit) this.renderCamera();
    this.clearInspection();
    this.cdr.markForCheck();
  }

  toggleNode(node: PositionedNode): void {
    this.selectedId = node.id;
    if (!node.expandable.length || this.expanding.has(node.id)) return;
    this.expansionError = '';
    const keys = node.expandable.map(side => branchKey(side, node.id));
    if (keys.every(key => this.expanded.has(key))) {
      keys.forEach(key => this.expanded.delete(key));
      this.relayout();
      return;
    }
    const missing = node.expandable.filter(side => !this.loaded.has(branchKey(side, node.id)));
    if (!missing.length) {
      keys.forEach(key => this.expanded.add(key));
      this.relayout();
      return;
    }
    if (!node.circular_uuid) return;
    const id = node.circular_uuid;
    this.expanding.add(node.id);
    this.requests.add(forkJoin(missing.map(side => this.service.getReferenceGraph(id, side, 1))).subscribe({
      next: graphs => {
        graphs.forEach((graph, index) => {
          this.merge(graph);
          this.loaded.add(branchKey(missing[index], node.id));
        });
        keys.forEach(key => this.expanded.add(key));
        this.expanding.delete(node.id);
        this.relayout();
      },
      error: () => {
        this.expanding.delete(node.id);
        this.expansionError = 'Could not expand this circular. Click it to retry.';
        this.cdr.markForCheck();
      },
    }));
  }

  get selectedNode(): ReferenceNode | undefined {
    return this.selectedId ? this.nodes.get(this.selectedId) : undefined;
  }

  openSelected(): void {
    const id = this.selectedNode?.circular_uuid;
    if (id && id !== this.circularId) this.circularSelected.emit(id);
  }

  label(node: ReferenceNode): string { return node.circular_number || node.title || node.id; }
  directionLabel(direction: GraphDirection): string {
    return direction === 'outgoing' ? 'References' : direction === 'incoming' ? 'Referenced by' : 'Both';
  }

  inspectNode(node: PositionedNode, event: Event): void {
    this.hoveredNode = node.id; this.hoveredEdge = null;
    const action = node.expandable.length ? (node.expanded ? 'Click to collapse' : 'Click to expand') : '';
    this.placeTooltip(event, node.title || this.label(node), this.label(node),
      [node.issuer, node.issue_date, !node.resolved ? 'Unresolved reference' : '', action].filter(Boolean).join(' · '));
  }

  inspectEdge(edge: PositionedEdge, event: Event): void {
    this.hoveredEdge = edge.key; this.hoveredNode = null;
    const source = this.nodes.get(edge.source)!;
    const target = this.nodes.get(edge.target)!;
    this.placeTooltip(event, `${this.label(source)} → ${this.label(target)}`,
      edge.relationship.replace(/_/g, ' '),
      [source.title, target.title, edge.matched_by === 'unresolved' ? 'Unresolved target' : ''].filter(Boolean).join(' · '));
  }

  private placeTooltip(event: Event, title: string, detail: string, meta: string): void {
    const rect = this.viewport.nativeElement.getBoundingClientRect();
    const pointer = event instanceof MouseEvent && event.type !== 'focus';
    const target = pointer ? rect : (event.currentTarget as Element).getBoundingClientRect();
    const x = pointer ? event.clientX - rect.left : target.left + target.width / 2 - rect.left;
    const y = pointer ? event.clientY - rect.top : target.top + target.height / 2 - rect.top;
    const width = Math.min(360, rect.width - 16);
    this.tooltip = { title, detail, meta,
      x: Math.max(8, Math.min(x - width / 2, rect.width - width - 8)),
      y, above: y > rect.height / 2,
    };
  }

  clearInspection(): void { this.tooltip = null; this.hoveredNode = null; this.hoveredEdge = null; }
  isEdgeLit(edge: PositionedEdge): boolean {
    return this.hoveredEdge === edge.key || (!!this.hoveredNode &&
      (edge.source === this.hoveredNode || edge.target === this.hoveredNode));
  }
  isNodeLit(id: string): boolean {
    if (this.hoveredNode === id) return true;
    if (!this.hoveredEdge) return false;
    const edge = this.edges.get(this.hoveredEdge);
    // hoveredEdge uses the same key as the stored edge.
    return edge?.source === id || edge?.target === id;
  }

  private readonly onWheel = (event: WheelEvent): void => {
    if (!this.layout.nodes.length || (event.target as Element | null)?.closest('.panzoom-exclude')) return;
    this.panzoom?.zoomWithWheel(event);
  };

  private renderCamera(): void {
    const camera = this.panzoom;
    if (!camera || this.destroyed) return;
    const viewport = this.viewport.nativeElement;
    const scale = camera.getScale();
    const pan = camera.getPan();
    const x = boundedAxis(pan.x, this.layout.width, viewport.clientWidth, scale);
    const y = boundedAxis(pan.y, this.layout.height, viewport.clientHeight - 28, scale);

    // Clamp before painting and keep subsequent gestures anchored to the visible position.
    if (x !== pan.x || y !== pan.y) {
      camera.pan(x, y, { animate: false, silent: true });
    }
    this.stage.nativeElement.style.transform = `scale(${scale}) translate(${x}px, ${y}px)`;
  }

  private readonly onCameraChange = (): void => {
    const scale = this.panzoom?.getScale() ?? 1;
    // Only the zoom limits affect the template. Keep intermediate frames outside Angular.
    const limitsChanged = (scale <= this.minScale) !== (this.scale <= this.minScale)
      || (scale >= this.maxScale) !== (this.scale >= this.maxScale);
    this.scale = scale;
    if (!limitsChanged && !this.tooltip) return;
    this.zone.run(() => {
      this.clearInspection();
      this.cdr.markForCheck();
    });
  };

  zoomIn(): void { this.panzoom?.zoomIn({ animate: false }); }
  zoomOut(): void { this.panzoom?.zoomOut({ animate: false }); }
  fitGraph(): void { this.needsFit = true; this.scheduleFit(); }

  private scheduleFit(): void {
    if (this.destroyed || !this.panzoom) return;
    cancelAnimationFrame(this.frame);
    this.zone.runOutsideAngular(() => {
      this.frame = requestAnimationFrame(() => {
        const viewport = this.viewport.nativeElement;
        const { width, height } = this.layout;
        if (!width || !height || !viewport.clientWidth || !viewport.clientHeight) return;
        const usableWidth = Math.max(1, viewport.clientWidth - 32);
        const usableHeight = Math.max(1, viewport.clientHeight - 60);
        const scale = Math.max(this.minScale, Math.min(1.5, usableWidth / width, usableHeight / height));
        this.panzoom?.zoom(scale, { animate: false });
        // Panzoom uses scale(s) translate(x,y), with origin explicitly 0 0.
        this.panzoom?.pan((viewport.clientWidth / scale - width) / 2,
          ((viewport.clientHeight - 28) / scale - height) / 2, { animate: false });
        this.needsFit = false;
      });
    });
  }

  ngOnDestroy(): void {
    this.destroyed = true;
    this.requests.unsubscribe();
    this.resizeObserver?.disconnect();
    cancelAnimationFrame(this.frame);
    this.viewport.nativeElement.removeEventListener('wheel', this.onWheel);
    this.stage.nativeElement.removeEventListener('panzoomchange', this.onCameraChange);
    this.panzoom?.destroy();
  }
}
