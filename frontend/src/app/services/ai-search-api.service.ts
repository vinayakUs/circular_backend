import { Injectable, computed, inject } from '@angular/core';
import { HttpClient } from '@angular/common/http';
import { Observable } from 'rxjs';
import { AuthService } from './auth.service';
import { environment } from '../../environments/environment';

export interface AiSummarySource {
  n: number;
  source: string;
  circular_id: string;
  circular_no: string;
  date: string;
  title: string;
  url: string;
}

export interface AiSearchResultItem {
  id: string;
  circular_id: string;
  circular_no: string;
  source: string;
  issue_date: string;
  title: string;
  url: string;
  department: string | null;
  applicable_to_nse: boolean | null;
  short_summary: string | null;
}

export interface AiSearchPayload {
  plan: { understood_as: string; [k: string]: unknown };
  response: {
    understood_as: string;
    summary: { label: string; text: string; sources: AiSummarySource[] } | null;
    results: AiSearchResultItem[];
    facets: { source: Record<string, number>; year: Record<string, number> };
    message: string | null;
    [k: string]: unknown;
  };
  route: string;
  steps: number;
}

export interface SearchPage {
  payload: AiSearchPayload | null;
  source: string;
  year: string;
}

@Injectable({ providedIn: 'root' })
export class AiSearchApiService {
  private http = inject(HttpClient);
  private baseUrl = environment.apiUrl;

  private readonly auth = inject(AuthService);
  private readonly account = computed(() => {
    const user = this.auth.user();
    return user ? 'user:' + (user.user_db_id || user.username) : 'guest';
  });
  private readonly pages = new Map<string, SearchPage>();
  private owner = '';

  // Only Back/Forward can reuse a page. A deliberate search always starts fresh.
  openPage(q: string, restore: boolean): SearchPage {
    const owner = this.account();
    if (owner !== this.owner) {
      this.pages.clear();
      this.owner = owner;
    }

    const cached = restore ? this.pages.get(q) : undefined;
    const page = cached ?? {
      payload: null,
      source: '',
      year: '',
    };
    this.pages.delete(q);
    this.pages.set(q, page);
    if (this.pages.size > 10) this.pages.delete(this.pages.keys().next().value!);
    return page;
  }

  search(q: string): Observable<AiSearchPayload> {
    return this.http.post<AiSearchPayload>(`${this.baseUrl}/api/search`, { q, summaries: true });
  }
}
