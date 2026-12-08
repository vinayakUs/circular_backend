import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { environment } from '../../environments/environment';
import { ReferenceGraph } from '../circular-reference-graph/circular-reference-graph.models';
import { CircularReferenceGraphService } from './circular-reference-graph.service';

describe('CircularReferenceGraphService', () => {
  let service: CircularReferenceGraphService;
  let http: HttpTestingController;
  beforeEach(() => {
    TestBed.configureTestingModule({ providers: [provideHttpClient(), provideHttpClientTesting()] });
    service = TestBed.inject(CircularReferenceGraphService);
    http = TestBed.inject(HttpTestingController);
  });
  afterEach(() => http.verify());

  it('requests the existing references endpoint with direction and depth', () => {
    const graph: ReferenceGraph = { root_id: 'id', direction: 'incoming', depth_requested: 1, depth_reached: 0, nodes: [], edges: [] };
    service.getReferenceGraph('id', 'incoming', 1).subscribe(result => expect(result).toEqual(graph));
    const request = http.expectOne(req => req.url === `${environment.apiUrl}/api/circulars/id/references`);
    expect(request.request.method).toBe('GET');
    expect(request.request.params.get('direction')).toBe('incoming');
    expect(request.request.params.get('depth')).toBe('1');
    request.flush(graph);
  });
});
