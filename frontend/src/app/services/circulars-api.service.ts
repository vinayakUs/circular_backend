import { Injectable, inject } from '@angular/core';
import { HttpClient, HttpParams } from '@angular/common/http';
import { Observable } from 'rxjs';
import { environment } from '../../environments/environment';
import { appendSources } from '../util/source.util';

export interface CountsResponse {
  total: number;
  sebi: number;
  nse: number;
}

export interface Signatory {
  name: string;
  designation: string;
  extracted_at: string;
}

export interface Circular {
  id: string;
  source: string;
  normalizedSource: string;
  circular_id: string;
  full_reference: string;
  department: string;
  title: string;
  issue_date: string;
  applicable_to_nse: boolean;
  status: string;
  url: string;
  signatories: Signatory[];
  is_active: boolean
}

export type SearchScope = 'all' | 'title' | 'content' | 'reference';

export type CircularListItem = Omit<Circular, 'url' | 'status' | 'signatories' | 'is_active'> & {
  signatories?: Signatory[];
  is_active?: boolean;
  match?: {
    matched_fields: string[];
    title_highlight: string | null;
    reference_highlight: string | null;
    snippets: { text: string }[];
  };
};

export interface PaginatedCircularsResponse<T = Circular> {
  data: {
    circulars: T[];
  };
  pagination: {
    limit: number;
    offset: number;
    total: number;
    hasNext: boolean;
    hasPrev: boolean;
  };
}

export interface CircularsResponse {
  items: Circular[];
  total: number;
}

export interface Citation {
  id: number;
  circular_id: string;
  circular_db_id: string | null;
  full_reference: string | null;
  title: string;
  source: string | null;
  url: string | null;
  chunk_id: string | null;
  chunk_index: number | null;
  text: string;
  score: number | null;
}

export interface SemanticSearchResponse {
  query: string;
  strategy: string;
  answer: string;
  citations: Citation[];
  rag_error?: string;
}

export interface SearchResponse {
  query: string;
  strategy: string;
  results: SearchResult[];
}

export interface SearchResult {
  id: string;
  score: number;
  chunkId: string;
  circularId: string;
  fullReference: string;
  department: string;
  source: string;
  title: string;
  issueDate: string;
  url: string;
  chunkIndex: number;
  // preview: string;
  highlights?: Record<string, string[]> | null;
  applicableToNse?: boolean;
}

export interface HighlightDetail {
  id: string;
  color: string;
  page: number;
  x: number;
  y: number;
  width: number;
  height: number;
}

export interface Expert {
  id?: string;
  dept_ids: string[];
  dept_names?: string[];
  title: string;
  text: string;
  highlights: any[];
  status?: 'open' | 'closed';
  created_by_user_id?: string;
  created_by_dep_id?: string;
  created_by_username?: string;
  created_at?: string;
}

export interface Signatory {
  name: string;
  designation: string;
  extracted_at: string;
}

export interface CircularDbLookupItem {
  id: string;
  matchedField: string;
  matchedValue: string;
}

export interface CircularDbLookupResponse {
  count: number;
  query: string;
  matches: CircularDbLookupItem[];
}

@Injectable({ providedIn: 'root' })
export class CircularsApiService {
  private http = inject(HttpClient);
  private baseUrl = environment.apiUrl;
  getCounts(): Observable<CountsResponse> {
    return this.http.get<CountsResponse>(
      `${this.baseUrl}/api/circulars/counts`
    );
  }

  getLatestCirculars(): Observable<PaginatedCircularsResponse> {
    const today: string = new Date().toISOString().split('T')[0];
    const url = `${this.baseUrl}/api/circulars?limit=100&offset=0&from_date=${today}&to_date=${today}`;
    return this.http.get<PaginatedCircularsResponse>(url);
  }

  getlookupCirculars(params: {
    q: string;
    field?: string;
    source?: string | string[];
    from_date?: string;
    to_date?: string;
    applicable_to_nse?: boolean | null;
    department?: string;
  }): Observable<CircularDbLookupResponse> {
    const queryParams = new URLSearchParams();
    if (params.q) queryParams.set('q', params.q);
    if (params.field) queryParams.set('field', params.field);
    // Narrow the picker's candidates to the active filters. `circular_nos`
    // is deliberately absent — the picker must not narrow itself.
    appendSources(queryParams, params.source);
    if (params.from_date) queryParams.set('from_date', params.from_date);
    if (params.to_date) queryParams.set('to_date', params.to_date);
    if (params.applicable_to_nse !== null && params.applicable_to_nse !== undefined) {
      queryParams.set('applicable_to_nse', params.applicable_to_nse.toString());
    }
    if (params.department) queryParams.set('department', params.department);

    const url = `${this.baseUrl}/api/circulars/lookup?${queryParams.toString()}`;
    return this.http.get<CircularDbLookupResponse>(url);
  }

  getCircularsv2(params: {
    source?: string | string[];
    limit?: number;
    offset?: number;
    from_date?: string;
    to_date?: string;
    search?: string;
    search_scope?: SearchScope;
    match_mode?: 'keyword' | 'phrase';
    applicable_to_nse?: boolean | null;
    signatory?: string[];
    circular_nos?: string[];
    department?: string;
    status?: string;
  }): Observable<PaginatedCircularsResponse<CircularListItem>> {
    const queryParams = new URLSearchParams();
    appendSources(queryParams, params.source);
    if (params.limit) queryParams.set('limit', params.limit.toString());
    if (params.offset !== undefined) queryParams.set('offset', params.offset.toString());
    if (params.from_date) queryParams.set('from_date', params.from_date);
    if (params.to_date) queryParams.set('to_date', params.to_date);
    if (params.search) {
      queryParams.set('search', params.search);
      queryParams.set('search_scope', params.search_scope ?? 'all');
      queryParams.set('match_mode', params.match_mode ?? 'keyword');
    } else {
      if (params.status) queryParams.set('status', params.status);
      params.signatory?.forEach(name => queryParams.append('signatory', name));
    }
    if (params.applicable_to_nse !== null && params.applicable_to_nse !== undefined) {
      queryParams.set('applicable_to_nse', params.applicable_to_nse.toString());
    }
    if (params.circular_nos) {
      params.circular_nos.forEach(n => queryParams.append('circular_no', n));
    }
    if (params.department) {
      queryParams.set('department', params.department);
    }

    const url = `${this.baseUrl}/api/circulars?${queryParams.toString()}`;
    return this.http.get<PaginatedCircularsResponse<CircularListItem>>(url);
  }
  semanticSearch(params: {
    query: string;
    strategy?: string;
    source?: string;
    from_date?: string;
    to_date?: string;
    applicable_to_nse?: boolean | null;
  }): Observable<SemanticSearchResponse> {
    return this.http.post<SemanticSearchResponse>(
      `${this.baseUrl}/api/circulars/search/hybrid`,
      { q: params.query, source: params.source, from_date: params.from_date, to_date: params.to_date, applicable_to_nse: params.applicable_to_nse }
    );
  }

  keywordSearch(params: {
    query: string;
    source?: string;
    from_date?: string;
    to_date?: string;
    applicable_to_nse?: boolean | null;
  }): Observable<SearchResponse> {
    return this.http.post<SearchResponse>(
      `${this.baseUrl}/api/circulars/search/bm25`,
      { q: params.query, source: params.source, from_date: params.from_date, to_date: params.to_date, applicable_to_nse: params.applicable_to_nse }
    );
  }

  keywordSearchV2(params: {
    query: string;
    source?: string;
    sort?: 'score' | 'date';
    matchMode?: 'keyword' | 'title' | 'phrase';
  }): Observable<SearchResponse> {
    return this.http.post<SearchResponse>(
      `${this.baseUrl}/api/circulars/search/bm25v2`,
      {
        q: params.query,
        source: params.source,
        sort: params.sort ?? 'score',
        match_mode: params.matchMode,
      }
    );
  }

  getCircularRecord(id: string): Observable<Circular> {
    return this.http.get<Circular>(
      `${this.baseUrl}/api/circulars/record/${id}`
    );
  }

  getActionItems(circularId: string): Observable<{ action_items: ActionItem[]; total: number }> {
    return this.http.get<{ action_items: ActionItem[]; total: number }>(
      `${this.baseUrl}/api/action-items?circular_id=${circularId}`
    );
  }

  getAvailableDepartments(): Observable<{ items: Department[] }> {
    return this.http.get<{ items: Department[] }>(
      `${this.baseUrl}/api/properties/department`
    );
  }

  getCircularDepartments(source?: string | string[]): Observable<{ sources: string[] | null; items: { name: string }[] }> {
    const queryParams = new URLSearchParams();
    appendSources(queryParams, source);
    const qs = queryParams.toString();
    const url = qs
      ? `${this.baseUrl}/api/circulars/departments?${qs}`
      : `${this.baseUrl}/api/circulars/departments`;
    return this.http.get<{ sources: string[] | null; items: { name: string }[] }>(url);
  }

  getSummary(recordId: string): Observable<{ summary: string }> {
    return this.http.get<{ summary: string }>(
      `${this.baseUrl}/api/circulars/${recordId}/summary`
    );
  }

  saveExperts(_circularId: string, _experts: Expert[], _originalIds: string[]): Observable<{ success: boolean }> {
    // DEPRECATED: snapshot endpoint removed. Use createExpert / updateExpert /
    // setExpertDepartments instead. Kept as a stub so dependent code still
    // type-checks during migration; remove once all callers are migrated.
    throw new Error('saveExperts is deprecated; use createExpert / updateExpert / setExpertDepartments');
  }

  createExpert(circularId: string, expert: {
    title: string;
    text: string;
    dept_ids: string[];
    highlights: any[];
  }): Observable<{ expert: Expert & { id: string } }> {
    return this.http.post<{ expert: Expert & { id: string } }>(
      `${this.baseUrl}/api/circulars/${circularId}/experts`,
      expert
    );
  }

  updateExpert(circularId: string, expertId: string, expert: {
    title: string;
    text: string;
    highlights: any[];
  }): Observable<{ success: boolean }> {
    return this.http.put<{ success: boolean }>(
      `${this.baseUrl}/api/circulars/${circularId}/experts/${expertId}`,
      expert
    );
  }

  setExpertDepartments(circularId: string, expertId: string, deptIds: string[]): Observable<{ success: boolean }> {
    return this.http.put<{ success: boolean }>(
      `${this.baseUrl}/api/circulars/${circularId}/experts/${expertId}/departments`,
      { dept_ids: deptIds }
    );
  }

  getExperts(circularId: string): Observable<{ experts: Expert[] }> {
    return this.http.get<{ experts: Expert[] }>(
      `${this.baseUrl}/api/circulars/${circularId}/experts`
    );
  }

  getComments(circularId: string, expertId: string): Observable<{ comments: any[] }> {
    return this.http.get<{ comments: any[] }>(
      `${this.baseUrl}/api/circulars/${circularId}/experts/${expertId}/comments`
    );
  }

  createComment(circularId: string, expertId: string, text: string): Observable<{ comment: any }> {
    return this.http.post<{ comment: any }>(
      `${this.baseUrl}/api/circulars/${circularId}/experts/${expertId}/comments`,
      { text }
    );
  }

  searchMentions(q: string, limit = 8): Observable<{ users: { id: string; user_id: string }[]; departments: { id: string; name: string }[] }> {
    const params = new HttpParams()
      .set('q', q ?? '')
      .set('limit', String(limit));
    return this.http.get<{ users: { id: string; user_id: string }[]; departments: { id: string; name: string }[] }>(
      `${this.baseUrl}/api/mentions/search`,
      { params }
    );
  }

  updateExpertStatus(circularId: string, expertId: string, status: 'open' | 'closed'): Observable<{ success: boolean }> {
    return this.http.patch<{ success: boolean }>(
      `${this.baseUrl}/api/circulars/${circularId}/experts/${expertId}/status`,
      { status }
    );
  }

  getSignatories(circularId: string): Observable<{ signatories: Signatory[] }> {
    return this.http.get<{ signatories: Signatory[] }>(
      `${this.baseUrl}/api/circulars/${circularId}/signatories`
    );
  }

  getAvailableSignatories(source?: string): Observable<{ items: { name: string }[] }> {
    const queryParams = new URLSearchParams();
    appendSources(queryParams, source);
    const qs = queryParams.toString();
    return this.http.get<{ items: { name: string }[] }>(
      qs ? `${this.baseUrl}/api/signatories?${qs}` : `${this.baseUrl}/api/signatories`
    );
  }

  getExpertsByDepartment(params: {
    department_id?: string;
    source?: string;
    status?: 'open' | 'closed';
    from_date?: string;
    to_date?: string;
    full_circular_no?: string;
    page?: number;
    page_size?: number;
  }): Observable<ExpertsByDepartmentResponse> {
    const queryParams = new URLSearchParams();
    if (params.department_id) queryParams.set('department_id', params.department_id);
    if (params.source) queryParams.set('source', params.source);
    if (params.status) queryParams.set('status', params.status);
    if (params.from_date) queryParams.set('from_date', params.from_date);
    if (params.to_date) queryParams.set('to_date', params.to_date);
    if (params.full_circular_no) queryParams.set('full_circular_no', params.full_circular_no);
    if (params.page) queryParams.set('page', String(params.page));
    if (params.page_size) queryParams.set('page_size', String(params.page_size));
    return this.http.get<ExpertsByDepartmentResponse>(
      `${this.baseUrl}/api/experts/by-department?${queryParams.toString()}`
    );
  }
}

export interface ExpertsByDepartmentResponse {
  experts: {
    items: ExpertWithCircular[];
    total: number;
    page: number;
    page_size: number;
    total_pages: number;
  };
  filters_applied: {
    department_id: string | null;
    source: string | null;
    from_date: string | null;
    to_date: string | null;
    full_circular_no: string | null;
  };
}

export interface ExpertWithCircular {
  id: string;
  expert_name: string;
  highlight_text: string;
  status?: 'open' | 'closed';
  created_at?: string;
  updated_at?: string;
  created_by?: string | null;
  circular: {
    id: string;
    full_reference: string;
    source: string;
    issue_date: string;
    title: string;
  };
}

interface ActionItem {
  id: string;
  action_item: string;
  circular_id: string;
  deadline: string | null;
  days_until_deadline: number | null;
  relative_deadline: string | null;
  created_at: string;
  updated_at: string;
}

export interface Department {
  id: string;
  name: string;
  type: string;
  archived?: boolean;
  metadata?: Record<string, unknown>;
  created_at: string;
  updated_at?: string;
}
