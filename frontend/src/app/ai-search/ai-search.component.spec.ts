import { TestBed } from '@angular/core/testing';
import { ActivatedRoute, Router, convertToParamMap } from '@angular/router';
import { of } from 'rxjs';
import { AiSearchComponent } from './ai-search.component';
import { AiSearchApiService, AiSearchPayload } from '../services/ai-search-api.service';
import { AuthService } from '../services/auth.service';
import { SearchHistoryService } from '../services/search-history.service';
import { provideHttpClient } from '@angular/common/http';

describe('AI search navigation', () => {
  it('restores results and filters on Back but refreshes on explicit submit', () => {
    const params = convertToParamMap({ q: 'abc' });
    const router = { getCurrentNavigation: () => null, lastSuccessfulNavigation: { trigger: 'imperative' } };
    TestBed.configureTestingModule({
      providers: [
        provideHttpClient(),
        { provide: AuthService, useValue: { user: () => ({ username: 'test' }) } },
        { provide: SearchHistoryService, useValue: { record: () => undefined } },
        { provide: Router, useValue: router },
        { provide: ActivatedRoute, useValue: { queryParamMap: of(params), snapshot: { queryParamMap: params } } },
      ],
    });
    const payload = { response: { results: [] } } as unknown as AiSearchPayload;
    const search = spyOn(TestBed.inject(AiSearchApiService), 'search').and.returnValue(of(payload));
    const first = TestBed.runInInjectionContext(() => new AiSearchComponent());
    first.ngOnInit();
    first.activeSource = 'SEBI';
    first.activeYear = '2026';
    first.ngOnDestroy();

    router.lastSuccessfulNavigation.trigger = 'popstate';
    const back = TestBed.runInInjectionContext(() => new AiSearchComponent());
    back.ngOnInit();
    expect(search).toHaveBeenCalledTimes(1);
    expect(back.payload).toBe(payload);
    expect(back.activeSource).toBe('SEBI');
    expect(back.activeYear).toBe('2026');
    back.submit();
    expect(search).toHaveBeenCalledTimes(2);
    back.ngOnDestroy();
  });
});
