import {
  branchKey, directionsFor, edgeKey, GraphDirection, GraphLayout, neighborCount,
  PositionedNode, ReferenceDirection, ReferenceEdge, ReferenceNode,
} from './circular-reference-graph.models';

const COLUMN_GAP = 180;
const ROW_GAP = 68;
const X_PAD = 90;
const Y_PAD = 90;

/** Walk each direction independently, exactly like the backend. */
export function layoutReferenceGraph(
  rootId: string, direction: GraphDirection, nodes: ReadonlyMap<string, ReferenceNode>,
  edges: Iterable<ReferenceEdge>, expanded: ReadonlySet<string>,
): GraphLayout {
  if (!nodes.has(rootId)) return { nodes: [], edges: [], width: 0, height: 0 };
  const allEdges = [...edges].filter(e => nodes.has(e.source) && nodes.has(e.target));
  const visibleEdges = new Map<string, ReferenceEdge>();
  const reachable = new Map<ReferenceDirection, Map<string, number>>();
  for (const side of directionsFor(direction)) {
    const adjacency = new Map<string, ReferenceEdge[]>();
    for (const edge of allEdges) {
      const from = side === 'outgoing' ? edge.source : edge.target;
      const list = adjacency.get(from) ?? [];
      list.push(edge);
      adjacency.set(from, list);
    }
    const distances = new Map<string, number>([[rootId, 0]]);
    const queue = [rootId];
    for (let i = 0; i < queue.length; i++) {
      const id = queue[i];
      if (!expanded.has(branchKey(side, id))) continue;
      for (const edge of adjacency.get(id) ?? []) {
        visibleEdges.set(edgeKey(edge), edge);
        const next = side === 'outgoing' ? edge.target : edge.source;
        if (!distances.has(next)) {
          distances.set(next, distances.get(id)! + 1);
          queue.push(next);
        }
      }
    }
    reachable.set(side, distances);
  }

  const ids = new Set<string>([rootId]);
  for (const distances of reachable.values()) for (const id of distances.keys()) ids.add(id);
  const columns = new Map<number, PositionedNode[]>();
  for (const id of ids) {
    const n = nodes.get(id)!;
    const incoming = reachable.get('incoming')?.get(id);
    const outgoing = reachable.get('outgoing')?.get(id);
    // A shared node gets one position. Prefer its shortest path, outgoing on ties.
    const column = id === rootId ? 0 : outgoing !== undefined &&
      (incoming === undefined || outgoing <= incoming) ? outgoing : -(incoming ?? 0);
    const expandable = directionsFor(direction).filter(side =>
      n.resolved && !!n.circular_uuid && reachable.get(side)?.has(id) && neighborCount(n, side) > 0,
    );
    const positioned: PositionedNode = {
      ...n, column, x: 0, y: 0, expandable,
      expanded: expandable.length > 0 && expandable.every(side => expanded.has(branchKey(side, id))),
    };
    const group = columns.get(column) ?? [];
    group.push(positioned);
    columns.set(column, group);
  }

  const levels = [...columns.keys()].sort((a, b) => a - b);
  const minColumn = levels[0];
  const maxColumn = levels[levels.length - 1];
  const maxRows = Math.max(...[...columns.values()].map(group => group.length));
  const width = 2 * X_PAD + (maxColumn - minColumn) * COLUMN_GAP;
  const height = 2 * Y_PAD + (maxRows - 1) * ROW_GAP;
  const placed = new Map<string, PositionedNode>();
  const edgeList = [...visibleEdges.values()];
  const neighbors = new Map<string, Set<string>>();
  for (const e of edgeList) {
    for (const [from, to] of [[e.source, e.target], [e.target, e.source]]) {
      const set = neighbors.get(from) ?? new Set<string>();
      set.add(to);
      neighbors.set(from, set);
    }
  }
  // Place the root first, then order each column by the median-ish mean of
  // already positioned neighbors. Stable label/ID ordering breaks ties.
  for (const level of [...levels].sort((a, b) => Math.abs(a) - Math.abs(b) || a - b)) {
    const group = columns.get(level)!;
    const score = (node: PositionedNode): number => {
      const ys = [...(neighbors.get(node.id) ?? [])].flatMap(id => {
        const y = placed.get(id)?.y;
        return y === undefined ? [] : [y];
      });
      return ys.length ? ys.reduce((sum, y) => sum + y, 0) / ys.length : height / 2;
    };
    group.sort((a, b) => score(a) - score(b) ||
      (a.circular_number ?? a.id).localeCompare(b.circular_number ?? b.id) || a.id.localeCompare(b.id));
    group.forEach((node, row) => {
      node.x = X_PAD + (level - minColumn) * COLUMN_GAP;
      node.y = height / 2 + (row - (group.length - 1) / 2) * ROW_GAP;
      placed.set(node.id, node);
    });
  }

  // Separate parallel relationships so each one remains individually inspectable.
  const parallel = new Map<string, ReferenceEdge[]>();
  for (const e of edgeList) {
    const pair = JSON.stringify([e.source, e.target].sort());
    const group = parallel.get(pair) ?? [];
    group.push(e);
    parallel.set(pair, group);
  }
  const offsets = new Map<string, number>();
  for (const group of parallel.values()) {
    group.sort((a, b) => edgeKey(a).localeCompare(edgeKey(b)));
    group.forEach((e, index) => offsets.set(edgeKey(e), (index - (group.length - 1) / 2) * 16));
  }
  const positionedEdges = edgeList.map(e => {
    const a = placed.get(e.source)!;
    const b = placed.get(e.target)!;
    const key = edgeKey(e);
    const offset = offsets.get(key) ?? 0;
    let path: string;
    if (a.id === b.id) {
      const bend = Math.max(18, 34 + offset);
      path = `M ${a.x + 5} ${a.y} C ${a.x + bend} ${a.y - bend}, ${a.x + bend} ${a.y + bend}, ${a.x} ${a.y + 5}`;
    } else if (a.column === b.column) {
      const bend = 45 + offset;
      const sign = Math.sign(b.y - a.y);
      path = `M ${a.x} ${a.y + sign * 5} C ${a.x + bend} ${a.y}, ${b.x + bend} ${b.y}, ${b.x} ${b.y - sign * 5}`;
    } else {
      const sign = Math.sign(b.x - a.x);
      const start = a.x + sign * 5;
      const end = b.x - sign * 7;
      const bend = (end - start) * .48;
      path = `M ${start} ${a.y} C ${start + bend} ${a.y + offset}, ${end - bend} ${b.y + offset}, ${end} ${b.y}`;
    }
    return { ...e, key, path };
  });
  return { nodes: [...placed.values()], edges: positionedEdges, width, height };
}
