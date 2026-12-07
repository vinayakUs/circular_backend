export type ReferenceDirection = 'incoming' | 'outgoing';
export type GraphDirection = ReferenceDirection | 'both';

/** Matches GET /api/circulars/:id/references, including unresolved stubs. */
export interface ReferenceNode {
  id: string;
  circular_uuid: string | null;
  circular_number: string | null;
  title: string | null;
  issuer: string | null;
  issue_date: string | null;
  resolved: boolean;
  incoming_level: number | null;
  outgoing_level: number | null;
  incoming_count?: number;
  outgoing_count?: number;
}

export interface ReferenceEdge {
  source: string;
  target: string;
  relationship: string;
  matched_by: 'uuid' | 'full_reference' | 'unresolved';
}

export interface ReferenceGraph {
  root_id: string;
  direction: GraphDirection;
  depth_requested: number;
  depth_reached: number;
  nodes: ReferenceNode[];
  edges: ReferenceEdge[];
}

export interface PositionedNode extends ReferenceNode {
  x: number;
  y: number;
  column: number;
  expandable: ReferenceDirection[];
  expanded: boolean;
}

export interface PositionedEdge extends ReferenceEdge {
  key: string;
  path: string;
}

export interface GraphLayout {
  nodes: PositionedNode[];
  edges: PositionedEdge[];
  width: number;
  height: number;
}

export const directionsFor = (direction: GraphDirection): ReferenceDirection[] =>
  direction === 'both' ? ['incoming', 'outgoing'] : [direction];

export const branchKey = (direction: ReferenceDirection, id: string): string =>
  JSON.stringify([direction, id]);

export const edgeKey = (edge: ReferenceEdge): string =>
  JSON.stringify([edge.source, edge.target, edge.relationship]);

export const neighborCount = (node: ReferenceNode, direction: ReferenceDirection): number =>
  (direction === 'incoming' ? node.incoming_count : node.outgoing_count) ?? 0;

export const graphLevel = (node: ReferenceNode, direction: ReferenceDirection): number | null =>
  direction === 'incoming' ? node.incoming_level : node.outgoing_level;
