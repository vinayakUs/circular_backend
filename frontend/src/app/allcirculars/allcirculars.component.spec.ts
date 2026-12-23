import { provideHttpClient } from '@angular/common/http';
import { HttpTestingController, provideHttpClientTesting } from '@angular/common/http/testing';
import { TestBed } from '@angular/core/testing';
import { provideRouter } from '@angular/router';
import { AllCircularsComponent } from './allcirculars.component';

describe('AllCircularsComponent search sorting', () => {
  it('sorts the submitted search, resets the page and keeps the order while paging', () => {
    TestBed.configureTestingModule({
      imports: [AllCircularsComponent],
      providers: [provideHttpClient(), provideHttpClientTesting(), provideRouter([])]
    });
    const http = TestBed.inject(HttpTestingController);
    const fixture = TestBed.createComponent(AllCircularsComponent);
    const component = fixture.componentInstance;
    const sortButtons = () => fixture.nativeElement.querySelectorAll('.search-sort button');
    const expectRequest = (expected: Record<string, string | null>) => {
      const request = http.expectOne(req => req.url.includes('/api/circulars?'));
      const params = new URL(request.request.url, location.origin).searchParams;
      for (const [key, value] of Object.entries(expected)) {
        expect(params.get(key)).withContext(key).toBe(value);
      }
      request.flush({ data: { circulars: [] }, pagination: { total: 25 } });
      fixture.detectChanges();
    };

    fixture.detectChanges();
    http.expectOne(req => req.url.includes('/api/signatories')).flush({ items: [] });
    http.expectOne(req => req.url.includes('/api/circulars/departments')).flush({ items: [] });
    expectRequest({ sort: null });
    expect(sortButtons().length).toBe(0);

    component.scope = 'title';
    component.exactPhrase = true;
    component.searchControl.setValue('margin collection');
    component.applySearch();
    expectRequest({ sort: 'score' });
    expect(sortButtons()[0].getAttribute('aria-pressed')).toBe('true');
    component.onNextPage();
    expectRequest({ offset: '10' });

    component.searchControl.setValue('unsubmitted text');
    component.scope = 'content';
    component.exactPhrase = false;
    sortButtons()[1].click();
    expectRequest({
      search: 'margin collection', search_scope: 'title', match_mode: 'phrase',
      source: 'SEBI', sort: 'date', offset: '0'
    });
    expect(sortButtons()[1].getAttribute('aria-pressed')).toBe('true');
    sortButtons()[1].click();
    http.expectNone(req => req.url.includes('/api/circulars?'));
    component.onNextPage();
    expectRequest({ sort: 'date', offset: '10' });
    component.onDepartmentSelect('MIRSD');
    expectRequest({ sort: 'date', department: 'MIRSD', offset: '0' });
    sortButtons()[0].click();
    expectRequest({ sort: 'score', department: 'MIRSD', offset: '0' });

    sortButtons()[1].click();
    expectRequest({ sort: 'date' });
    component.searchControl.setValue('');
    component.applySearch();
    expectRequest({ sort: null });
    expect(sortButtons().length).toBe(0);
    component.searchControl.setValue('margin');
    component.applySearch();
    expectRequest({ sort: 'score' });
    http.verify();
  });
});
