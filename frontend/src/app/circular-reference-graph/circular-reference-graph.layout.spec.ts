import { layoutReferenceGraph } from './circular-reference-graph.layout';
import { branchKey, ReferenceEdge, ReferenceNode } from './circular-reference-graph.models';

const node = (id: string, resolved = true): ReferenceNode => ({
  id, circular_uuid: resolved ? id : null, circular_number: id, title: id,
  issuer: 'NSE', issue_date: null, resolved, incoming_level: null, outgoing_level: null,
  incoming_count: 2, outgoing_count: 2,
});
const edge = (source: string, target: string, relationship = 'references'): ReferenceEdge =>
  ({ source, target, relationship, matched_by: 'uuid' });
const map = (...ids: string[]) => new Map(ids.map(id => [id, node(id)]));
const opened = (...ids: string[]) => new Set(ids.map(id => branchKey('outgoing', id)));

describe('layoutReferenceGraph', () => {
  it('keeps a shared descendant visible until every path is collapsed', () => {
    const nodes = map('A', 'B', 'C', 'D');
    const edges = [edge('A', 'B'), edge('A', 'C'), edge('B', 'D'), edge('C', 'D')];
    const first = layoutReferenceGraph('A', 'outgoing', nodes, edges, opened('A', 'B', 'C'));
    expect(first.nodes.filter(n => n.id === 'D').length).toBe(1);
    expect(first.edges.length).toBe(4);
    const second = layoutReferenceGraph('A', 'outgoing', nodes, edges, opened('A', 'C'));
    expect(second.nodes.some(n => n.id === 'D')).toBeTrue();
    expect(second.edges.length).toBe(3);
    expect(layoutReferenceGraph('A', 'outgoing', nodes, edges, opened('A')).nodes.some(n => n.id === 'D')).toBeFalse();
  });

  it('terminates on cycles and self references', () => {
    const result = layoutReferenceGraph('A', 'outgoing', map('A', 'B'),
      [edge('A', 'B'), edge('B', 'A'), edge('A', 'A')], opened('A', 'B'));
    expect(result.nodes.length).toBe(2);
    expect(result.edges.length).toBe(3);
    expect(result.edges.every(e => !e.path.includes('NaN'))).toBeTrue();
  });

  it('walks incoming and outgoing independently, keeping original edge direction', () => {
    const result = layoutReferenceGraph('A', 'both', map('A', 'B', 'C', 'D'),
      [edge('B', 'A'), edge('A', 'C'), edge('B', 'D')],
      new Set([branchKey('incoming', 'A'), branchKey('outgoing', 'A'), branchKey('incoming', 'B')]));
    expect(result.nodes.find(n => n.id === 'B')?.column).toBe(-1);
    expect(result.nodes.find(n => n.id === 'C')?.column).toBe(1);
    expect(result.nodes.some(n => n.id === 'D')).toBeFalse();
    expect(result.edges.some(e => e.source === 'B' && e.target === 'A')).toBeTrue();
  });

  it('displays unresolved references without offering expansion', () => {
    const nodes = map('A');
    nodes.set('number:UNKNOWN', node('number:UNKNOWN', false));
    const result = layoutReferenceGraph('A', 'outgoing', nodes,
      [edge('A', 'number:UNKNOWN')], opened('A'));
    expect(result.nodes.find(n => n.id === 'number:UNKNOWN')?.expandable).toEqual([]);
  });

  it('generates distinct paths for parallel relationships', () => {
    const result = layoutReferenceGraph('A', 'outgoing', map('A', 'B'),
      [edge('A', 'B'), edge('A', 'B', 'modifies')], opened('A'));
    expect(new Set(result.edges.map(e => e.path)).size).toBe(2);
  });

  it('ignores edges with missing endpoints and handles a root without references', () => {
    const result = layoutReferenceGraph('A', 'outgoing', map('A'), [edge('A', 'B')], opened('A'));
    expect(result.nodes.length).toBe(1);
    expect(result.edges.length).toBe(0);
    expect(layoutReferenceGraph('missing', 'outgoing', map('A'), [], opened('A')).nodes).toEqual([]);
  });
});
