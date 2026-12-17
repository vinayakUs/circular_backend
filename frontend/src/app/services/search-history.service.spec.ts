import { signal } from '@angular/core';
import { TestBed } from '@angular/core/testing';
import { AuthService } from './auth.service';
import { SearchHistoryService } from './search-history.service';

describe('SearchHistoryService', () => {
  it('keeps ten distinct searches per account and clears only the current list', () => {
    const user = signal({ username: 'test-alpha' });
    spyOn(Storage.prototype, 'getItem').and.returnValue(null);
    spyOn(Storage.prototype, 'setItem');
    spyOn(Storage.prototype, 'removeItem');
    TestBed.configureTestingModule({
      providers: [{ provide: AuthService, useValue: { user } }],
    });
    const history = TestBed.inject(SearchHistoryService);
    for (let i = 0; i < 11; i++) history.record('query ' + i);
    history.record(' QUERY 5 ');
    history.record('   ');
    expect(history.recent().length).toBe(10);
    expect(history.recent()[0]).toBe('QUERY 5');
    expect(history.recent()).not.toContain('query 0');
    expect(history.recent()).not.toContain('query 5');
    user.set({ username: 'test-beta' });
    expect(history.recent()).toEqual([]);
    history.record('other');
    history.clear();
    expect(history.recent()).toEqual([]);
    user.set({ username: 'test-alpha' });
    expect(history.recent()[0]).toBe('QUERY 5');
  });
});
