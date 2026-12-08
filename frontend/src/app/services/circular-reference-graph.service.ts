import { HttpClient } from '@angular/common/http';
import { inject, Injectable } from '@angular/core';
import { Observable } from 'rxjs';
import { environment } from '../../environments/environment';
import { GraphDirection, ReferenceGraph } from '../circular-reference-graph/circular-reference-graph.models';

@Injectable({ providedIn: 'root' })
export class CircularReferenceGraphService {
  private readonly http = inject(HttpClient);

  getReferenceGraph(recordId: string, direction: GraphDirection = 'outgoing',
                    depth = 2): Observable<ReferenceGraph> {
    return this.http.get<ReferenceGraph>(
      `${environment.apiUrl}/api/circulars/${encodeURIComponent(recordId)}/references`,
      { params: { direction, depth: String(depth) } },
    );
  }
}
